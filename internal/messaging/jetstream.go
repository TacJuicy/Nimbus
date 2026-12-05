package messaging

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"nimbus/internal/database"
)

type Broker struct {
	JS     jetstream.JetStream
	Jobs   jetstream.Consumer
	Events jetstream.Stream
}

func Setup(ctx context.Context, nc *nats.Conn, ackWait time.Duration) (Broker, error) {
	var broker Broker
	js, err := jetstream.New(nc)
	if err != nil {
		return broker, err
	}
	broker.JS = js
	jobs, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "NIMBUS_JOBS", Subjects: []string{"nimbus.jobs.*"}, Retention: jetstream.WorkQueuePolicy, Discard: jetstream.DiscardNew})
	if err != nil {
		return broker, err
	}
	broker.Jobs, err = jobs.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "workers", AckPolicy: jetstream.AckExplicitPolicy, AckWait: ackWait, MaxDeliver: -1, MaxAckPending: 8192})
	if err != nil {
		return broker, err
	}
	broker.Events, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "NIMBUS_EVENTS", Subjects: []string{"nimbus.events.*"}, MaxAge: 24 * time.Hour})
	if err != nil {
		return broker, err
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "NIMBUS_DEAD", Subjects: []string{"nimbus.dead.*"}, MaxAge: 7 * 24 * time.Hour})
	return broker, err
}

func RelayOne(ctx context.Context, store database.Store, js jetstream.JetStream) (bool, error) {
	tx, err := store.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var id int64
	var subject string
	var payload []byte
	err = tx.QueryRow(ctx, `SELECT id,subject,payload FROM outbox_events WHERE published_at IS NULL ORDER BY id LIMIT 1
 FOR UPDATE SKIP LOCKED`).Scan(&id, &subject, &payload)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	msg := nats.NewMsg(subject)
	msg.Data = payload
	msg.Header.Set(nats.MsgIdHdr, "outbox-"+strconv.FormatInt(id, 10))
	msg.Header.Set("Nimbus-Event-ID", strconv.FormatInt(id, 10))
	if _, err = js.PublishMsg(ctx, msg); err != nil {
		return false, fmt.Errorf("publish outbox %d: %w", id, err)
	}
	if _, err = tx.Exec(ctx, "UPDATE outbox_events SET published_at=now() WHERE id=$1", id); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

func Notify(ctx context.Context, nc *nats.Conn, events jetstream.Stream) error {
	consumer, err := events.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "notifications", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 10 * time.Second,
	})
	if err != nil {
		return err
	}
	messages, err := consumer.Messages(jetstream.PullMaxMessages(32), jetstream.PullExpiry(2*time.Second))
	if err != nil {
		return err
	}
	defer messages.Stop()
	stop := context.AfterFunc(ctx, messages.Stop)
	defer stop()
	for ctx.Err() == nil {
		msg, err := messages.Next()
		if err != nil {
			return err
		}
		output := nats.NewMsg("nimbus.live")
		output.Data = msg.Data()
		output.Header = msg.Headers()
		if err = nc.PublishMsg(output); err == nil {
			flush, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = nc.FlushWithContext(flush)
			cancel()
		}
		if err != nil {
			_ = msg.NakWithDelay(time.Second)
			continue
		}
		_ = msg.Ack()
	}
	return ctx.Err()
}
