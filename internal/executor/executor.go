package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/jpeg"
	"image/png"
	"math/big"
	"strings"
	"time"
)

type Input struct {
	N       int             `json:"n"`
	Text    string          `json:"text"`
	A       [][]float64     `json:"a"`
	B       [][]float64     `json:"b"`
	Data    json.RawMessage `json:"data"`
	Seconds int             `json:"seconds"`
	Image   string          `json:"image"`
	Width   int             `json:"width"`
	Height  int             `json:"height"`
}

type Progress func(int) error
type Executor func(context.Context, Input, Progress) (any, error)

var workloads = map[string]Executor{
	"prime": primes, "fibonacci": fibonacci, "matrix": matrix, "sha256": checksum,
	"json": processJSON, "simulation": simulation, "resize": resize,
}

func Parse(kind string, raw json.RawMessage) (Input, error) {
	var i Input
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &i) != nil {
		return i, errors.New("input must be a JSON object")
	}
	valid := false
	switch kind {
	case "prime":
		valid = i.N >= 2 && i.N <= 1000000
	case "fibonacci":
		valid = i.N >= 0 && i.N <= 10000
	case "matrix":
		valid = rectangular(i.A) && rectangular(i.B) && len(i.A[0]) == len(i.B)
	case "sha256":
		valid = len(i.Text) <= 200000
	case "json":
		valid = len(i.Data) > 0
	case "simulation":
		valid = i.Seconds >= 1 && i.Seconds <= 600
	case "resize":
		_, _, err := decodeConfig(i.Image)
		valid = err == nil && i.Width > 0 && i.Height > 0 && i.Width <= 512 && i.Height <= 512
	}
	if !valid {
		return i, errors.New("unknown workload or input outside workload limits")
	}
	return i, nil
}

func Run(ctx context.Context, kind string, raw json.RawMessage, progress Progress) (any, error) {
	i, err := Parse(kind, raw)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return workloads[kind](ctx, i, progress)
}

func primes(ctx context.Context, i Input, p Progress) (any, error) {
	composite := make([]bool, i.N+1)
	count, last := 0, 0
	for n := 2; n <= i.N; n++ {
		if n%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if composite[n] {
			continue
		}
		count++
		last = n
		if n <= i.N/n {
			for j := n * n; j <= i.N; j += n {
				composite[j] = true
			}
		}
	}
	return map[string]int{"count": count, "largest": last}, nil
}
func fibonacci(ctx context.Context, i Input, p Progress) (any, error) {
	a, b := big.NewInt(0), big.NewInt(1)
	for n := 0; n < i.N; n++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		a.Add(a, b)
		a, b = b, a
	}
	return a.String(), nil
}
func rectangular(m [][]float64) bool {
	if len(m) == 0 || len(m) > 128 || len(m[0]) == 0 || len(m[0]) > 128 {
		return false
	}
	for _, row := range m {
		if len(row) != len(m[0]) {
			return false
		}
		for _, value := range row {
			if value < -1e100 || value > 1e100 {
				return false
			}
		}
	}
	return true
}
func matrix(ctx context.Context, i Input, p Progress) (any, error) {
	result := make([][]float64, len(i.A))
	for x, row := range i.A {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result[x] = make([]float64, len(i.B[0]))
		for k, value := range row {
			for y, b := range i.B[k] {
				result[x][y] += value * b
			}
		}
	}
	return result, nil
}
func checksum(_ context.Context, i Input, _ Progress) (any, error) {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(i.Text))), nil
}
func processJSON(_ context.Context, i Input, _ Progress) (any, error) {
	var out bytes.Buffer
	if err := json.Compact(&out, i.Data); err != nil {
		return nil, err
	}
	return map[string]any{"bytes": out.Len(), "data": json.RawMessage(out.Bytes())}, nil
}
func simulation(ctx context.Context, i Input, p Progress) (any, error) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for step := 1; step <= i.Seconds; step++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if err := p(step * 100 / i.Seconds); err != nil {
				return nil, err
			}
		}
	}
	return map[string]int{"seconds": i.Seconds}, nil
}
func decodeConfig(encoded string) ([]byte, image.Config, error) {
	data, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil || len(data) > 180000 {
		return nil, image.Config{}, errors.New("invalid or oversized image")
	}
	config, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || config.Width <= 0 || config.Height <= 0 || config.Width > 2048 || config.Height > 2048 {
		return nil, image.Config{}, errors.New("unsupported image dimensions or format")
	}
	return data, config, nil
}
func resize(ctx context.Context, i Input, _ Progress) (any, error) {
	data, config, err := decodeConfig(i.Image)
	if err != nil {
		return nil, err
	}
	src, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	output := image.NewNRGBA(image.Rect(0, 0, i.Width, i.Height))
	for y := 0; y < i.Height; y++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for x := 0; x < i.Width; x++ {
			output.SetNRGBA(x, y, color.NRGBAModel.Convert(src.At(src.Bounds().Min.X+x*config.Width/i.Width, src.Bounds().Min.Y+y*config.Height/i.Height)).(color.NRGBA))
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, output); err != nil {
		return nil, err
	}
	return map[string]any{"png": base64.StdEncoding.EncodeToString(buf.Bytes()), "width": i.Width, "height": i.Height}, nil
}
