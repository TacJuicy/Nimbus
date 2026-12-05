"use client";

import { FormEvent, useCallback, useEffect, useState } from "react";
import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

type Task = { id: string; name: string; type: string; status: string; progress: number; priority: number; result: unknown; error: string | null };
type Worker = { id: string; status: string; cpu: number; memory: number; active: number; available_slots: number; last_heartbeat: string; uptime_seconds: number };
type Scaling = { id: number; desired_replicas: number; previous_replicas: number; reason: string; created_at: string };
type Stats = Partial<Record<"total" | "running" | "completed" | "failed" | "pending" | "active_workers" | "queue_depth" | "average_ms" | "throughput_per_minute" | "worker_utilization" | "cpu" | "memory" | "desired_workers", number | null>> & { scaling_policy?: Record<string, number> };
type Sample = { time: string; throughput: number; latency: number; queue: number; cpu: number; memory: number; workers: number; replicas: number; failure: number };
const pages = ["Overview", "Tasks", "Workers", "Auto-scaling", "Monitoring"] as const;
const priorities = ["Low", "Medium", "High", "Critical"];
const examples: Record<string, unknown> = {
  prime: { n: 10000 }, fibonacci: { n: 100 }, matrix: { a: [[1, 2]], b: [[3], [4]] },
  sha256: { text: "Nimbus" }, json: { data: { example: true } }, simulation: { seconds: 10 },
  resize: { image: "", width: 128, height: 128 },
};
async function api<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch("/api/v1" + path, { ...options, cache: "no-store" });
  const body = await response.json();
  if (!response.ok) throw Object.assign(new Error(body.error ?? "Request failed"), { status: response.status });
  return body;
}
function post(body?: unknown): RequestInit {
  return { method: "POST", headers: { "Content-Type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) };
}
function number(value: number | null | undefined, decimals = 0) {
  return value == null ? "—" : value.toLocaleString(undefined, { maximumFractionDigits: decimals });
}
function Chart({ title, data, series }: { title: string; data: Sample[]; series: keyof Sample }) {
  return <section className="panel"><h2>{title}</h2><div className="chart">
    {data.length === 0 ? <p className="empty">Waiting for a measurement.</p> :
      <ResponsiveContainer width="100%" height="100%"><AreaChart data={data}>
        <CartesianGrid stroke="#202b3c" vertical={false} /><XAxis dataKey="time" minTickGap={32} stroke="#9aaac1" tick={{ fontSize: 11 }} />
        <YAxis stroke="#9aaac1" width={42} tick={{ fontSize: 11 }} /><Tooltip contentStyle={{ background: "#101b2d", borderColor: "#27364d" }} />
        <Area type="monotone" dataKey={series} stroke="#65e4ca" fill="#65e4ca" fillOpacity={0.17} isAnimationActive={false} />
      </AreaChart></ResponsiveContainer>}
  </div></section>;
}
export default function Dashboard() {
  const [session, setSession] = useState<"checking" | "signed-in" | "signed-out">("checking");
  const [page, setPage] = useState<(typeof pages)[number]>("Overview");
  const [stats, setStats] = useState<Stats>({});
  const [samples, setSamples] = useState<Sample[]>([]);
  const [tasks, setTasks] = useState<Task[]>([]);
  const [workers, setWorkers] = useState<Worker[]>([]);
  const [scaling, setScaling] = useState<Scaling[]>([]);
  const [selected, setSelected] = useState<{ task: Task; events: unknown[]; attempts: unknown[] } | null>(null);
  const [status, setStatus] = useState("");
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const [kind, setKind] = useState("simulation");
  const [input, setInput] = useState(JSON.stringify(examples.simulation, null, 2));
  const [register, setRegister] = useState(false);
  const [live, setLive] = useState(false);
  const [error, setError] = useState("");
  const [submitted, setSubmitted] = useState(false);

  const report = useCallback((err: unknown) => {
    if ((err as { status?: number })?.status === 401) setSession("signed-out");
    else setError(err instanceof Error ? err.message : "Request failed");
  }, []);
  useEffect(() => {
    api("/auth/me").then(() => setSession("signed-in"), err => {
      setSession("signed-out");
      if (err.status !== 401) report(err);
    });
  }, [report]);

  const load = useCallback(async (signal?: AbortSignal) => {
    const options = { signal };
    const filters = new URLSearchParams({ status, q: search, limit: "15", offset: String(offset) });
    const [overview, jobs, nodes, changes] = await Promise.all([
      api<Stats>("/system/stats", options), api<{ items: Task[] }>("/tasks?" + filters, options),
      api<{ items: Worker[] }>("/workers?limit=100", options), api<{ items: Scaling[] }>("/system/scaling-events?limit=50", options),
    ]);
    if (signal?.aborted) return;
    setStats(overview); setTasks(jobs.items); setWorkers(nodes.items); setScaling(changes.items);
    const now = new Date();
    setSamples(old => [...old.slice(-59), {
      time: now.toLocaleTimeString([], { hour12: false }), throughput: overview.throughput_per_minute ?? 0,
      latency: overview.average_ms ?? 0, queue: overview.queue_depth ?? 0, cpu: overview.cpu ?? 0, memory: overview.memory ?? 0,
      workers: overview.active_workers ?? 0, replicas: overview.desired_workers ?? overview.active_workers ?? 0,
      failure: 100 * (overview.failed ?? 0) / Math.max(1, (overview.failed ?? 0) + (overview.completed ?? 0)),
    }]);
  }, [status, search, offset]);
  useEffect(() => {
    if (session !== "signed-in") return;
    const lifetime = new AbortController();
    let busy = false;
    let reconnect: ReturnType<typeof setTimeout>;
    let refreshTimer: ReturnType<typeof setTimeout>;
    let socket: WebSocket;
    const refresh = () => {
      if (busy || lifetime.signal.aborted) return;
      busy = true;
      load(lifetime.signal).catch(err => { if (!lifetime.signal.aborted) report(err); }).finally(() => { busy = false; });
    };
    const connect = () => {
      const protocol = location.protocol === "https:" ? "wss:" : "ws:";
      socket = new WebSocket(protocol + "//" + location.host + "/ws/events");
      socket.onopen = () => { if (!lifetime.signal.aborted) { setLive(true); refresh(); } };
      socket.onmessage = event => {
        const update = JSON.parse(event.data) as { task_id?: string; progress?: number; status?: string };
        if (update.task_id) {
          setTasks(old => old.map(item => item.id === update.task_id ? { ...item, progress: update.progress ?? item.progress, status: update.status ?? item.status } : item));
          setSelected(old => old && old.task.id === update.task_id ? { ...old, task: { ...old.task, progress: update.progress ?? old.task.progress, status: update.status ?? old.task.status } } : old);
        }
        clearTimeout(refreshTimer);
        refreshTimer = setTimeout(refresh, 500);
      };
      socket.onclose = () => {
        if (lifetime.signal.aborted) return;
        setLive(false);
        reconnect = setTimeout(connect, 3000);
      };
    };
    connect();
    refresh();
    const poll = setInterval(refresh, 6000);
    return () => {
      lifetime.abort(); clearInterval(poll); clearTimeout(reconnect); clearTimeout(refreshTimer); socket?.close();
    };
  }, [session, load, report]);

  const viewedID = selected?.task.id;
  const viewedProgress = selected?.task.progress;
  const viewedStatus = selected?.task.status;
  useEffect(() => {
    if (!viewedID) return;
    const lifetime = new AbortController();
    const options = { signal: lifetime.signal };
    const path = "/tasks/" + viewedID;
    Promise.all([
      api<Task>(path, options),
      api<{ items: unknown[] }>(path + "/logs", options),
      api<{ items: unknown[] }>(path + "/attempts", options),
    ]).then(([task, events, attempts]) => {
      if (lifetime.signal.aborted) return;
      setSelected(old => old?.task.id === viewedID ? { task, events: events.items, attempts: attempts.items } : old);
    }).catch(err => { if (!lifetime.signal.aborted) report(err); });
    return () => lifetime.abort();
  }, [viewedID, viewedProgress, viewedStatus, report]);

  async function auth(event: FormEvent<HTMLFormElement>) {
    event.preventDefault(); setError("");
    const values = Object.fromEntries(new FormData(event.currentTarget));
    try {
      if (register) await api("/auth/register", post(values));
      await api("/auth/login", post(values));
      setRegister(false);
      setSession("signed-in");
    } catch (err) { setError(err instanceof Error ? err.message : "Sign-in failed"); }
  }
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault(); setError(""); setSubmitted(false);
    const form = event.currentTarget;
    const values = new FormData(form);
    try {
      const task = await api<Task>("/tasks", {
        ...post({ name: values.get("name"), type: kind, input: JSON.parse(input), priority: Number(values.get("priority")),
          timeout_seconds: Number(values.get("timeout")), max_retries: Number(values.get("retries")), delay_seconds: Number(values.get("delay")) }),
        headers: { "Content-Type": "application/json", "Idempotency-Key": Array.from(crypto.getRandomValues(new Uint8Array(16)), byte => byte.toString(16).padStart(2, "0")).join("") },
      });
      setSubmitted(true);
      await Promise.all([load(), inspect(task.id)]);
    } catch (err) { report(err); }
  }
  async function inspect(id: string) {
    try {
      const [task, events, attempts] = await Promise.all([
        api<Task>("/tasks/" + id), api<{ items: unknown[] }>("/tasks/" + id + "/logs"), api<{ items: unknown[] }>("/tasks/" + id + "/attempts"),
      ]);
      setSelected({ task, events: events.items, attempts: attempts.items });
    } catch (err) { report(err); }
  }
  async function mutate(id: string, action: string) {
    setError("");
    try { await api("/tasks/" + id + "/" + action, post()); await Promise.all([load(), inspect(id)]); }
    catch (err) { report(err); }
  }

  async function signOut() {
    try {
      const response = await fetch("/api/v1/auth/logout", { method: "POST" });
      if (!response.ok && response.status !== 401) throw new Error("Could not sign out");
      setSession("signed-out");
      setSelected(null); setSamples([]); setTasks([]); setStats({}); setWorkers([]); setScaling([]);
      setLive(false);
    } catch (err) { report(err); }
  }

  if (session !== "signed-in") return <main className="auth">
    <section className="panel auth-panel"><div className="brand"><span>◈</span> Nimbus</div>
      <h1>{session === "checking" ? "Connecting…" : register ? "Create an account" : "Sign in"}</h1>
      {session !== "checking" && <form onSubmit={auth}>
        <label>Email<input type="email" name="email" required autoComplete="email" /></label>
        <label>Password<input type="password" name="password" required minLength={12} maxLength={72} autoComplete={register ? "new-password" : "current-password"} /></label>
        {error && <p role="alert" className="error">{error}</p>}
        <button className="primary">{register ? "Create account" : "Sign in"}</button>
        <button type="button" className="text-button" onClick={() => { setRegister(!register); setError(""); }}>{register ? "Use an existing account" : "Create an account"}</button>
      </form>}
    </section>
  </main>;

  return <div className="shell">
    <aside className="sidebar">
      <div className="brand"><span>◈</span> Nimbus</div>
      <nav aria-label="Dashboard">{pages.map(item => <button key={item} aria-current={page === item ? "page" : undefined} onClick={() => setPage(item)}>{item}</button>)}<button onClick={signOut}>Sign out</button></nav>
    </aside>
    <main className="workspace">
      <header><h1>{page}</h1><span className="connection"><i data-live={live} />{live ? "Live updates" : "Reconnecting"}</span></header>
      {error && <div className="panel error banner" role="alert">{error}<button onClick={() => setError("")}>Dismiss</button></div>}
      {page === "Overview" && <>
        <div className="tiles">{[
          ["Total tasks", stats.total], ["Running", stats.running], ["Completed", stats.completed], ["Failed", stats.failed],
          ["Pending", stats.pending], ["Active workers", stats.active_workers], ["Queue depth", stats.queue_depth],
          ["Average duration", stats.average_ms, " ms"], ["Throughput", stats.throughput_per_minute, " / min"],
          ["Slot utilization", stats.worker_utilization, "%"],
        ].map(([label, value, unit]) => <section key={String(label)} className="panel tile"><h2>{label}</h2><strong>{number(value as number | undefined, 1)}<small>{value == null ? "" : unit}</small></strong></section>)}</div>
        <div className="charts"><Chart title="Tasks completed per minute" data={samples} series="throughput" /><Chart title="Queued tasks" data={samples} series="queue" /></div>
      </>}
      {page === "Tasks" && <>
        <section className="panel"><h2>Submit a task</h2><form onSubmit={submit} className="task-form">
          <label>Task name<input name="name" required maxLength={120} /></label>
          <label>Workload<select value={kind} onChange={event => { setKind(event.target.value); setInput(JSON.stringify(examples[event.target.value], null, 2)); }}>{Object.keys(examples).map(type => <option key={type}>{type}</option>)}</select></label>
          <label>Priority<select name="priority" defaultValue={1}>{priorities.map((p, i) => <option key={p} value={i}>{p}</option>)}</select></label>
          <label>Timeout (seconds)<input type="number" name="timeout" min={1} max={3600} defaultValue={30} required /></label>
          <label>Retries<input type="number" name="retries" min={0} max={10} defaultValue={2} required /></label>
          <label>Delay (seconds)<input type="number" name="delay" min={0} max={86400} defaultValue={0} required /></label>
          <label className="wide">Input JSON<textarea rows={5} value={input} onChange={event => setInput(event.target.value)} required /></label>
          <button className="primary">Submit task</button>{submitted && <p role="status">Task submitted.</p>}
        </form></section>
        <section className="panel"><h2>Task history</h2><div className="filters">
          <label>Search<input type="search" value={search} onChange={event => { setSearch(event.target.value); setOffset(0); }} /></label>
          <label>State<select value={status} onChange={event => { setStatus(event.target.value); setOffset(0); }}>
            <option value="">All states</option>{["PENDING", "QUEUED", "RUNNING", "RETRYING", "COMPLETED", "FAILED", "CANCELLED"].map(x => <option key={x}>{x}</option>)}
          </select></label>
        </div><div className="data-table"><table><thead><tr><th>Name</th><th>Workload</th><th>Priority</th><th>Status</th><th>Progress</th><th>Actions</th></tr></thead>
          <tbody>{tasks.map(t => <tr key={t.id}><td><button className="text-button" onClick={() => inspect(t.id)}>{t.name}</button></td><td>{t.type}</td><td>{priorities[t.priority]}</td><td><span className="state" data-state={t.status}>{t.status}</span></td><td>{t.progress}%</td>
            <td>{t.status === "FAILED" ? <button onClick={() => mutate(t.id, "retry")}>Retry</button> :
              !["COMPLETED", "CANCELLED"].includes(t.status) && <button onClick={() => mutate(t.id, "cancel")}>Cancel</button>}</td></tr>)}</tbody>
        </table>{!tasks.length && <p className="empty">No tasks for this view.</p>}</div>
        <div className="filters"><button disabled={offset === 0} onClick={() => setOffset(offset - 15)}>Previous</button><button disabled={tasks.length < 15} onClick={() => setOffset(offset + 15)}>Next</button></div></section>
        {selected && <section className="panel"><div className="section-head"><h2>{selected.task.name}</h2><button onClick={() => inspect(selected.task.id)}>Refresh details</button><button onClick={() => setSelected(null)}>Close</button></div>
          <p>{selected.task.status} · {selected.task.progress}%</p>
          {selected.task.error && <p className="error">{selected.task.error}</p>}
          <details open><summary>Result</summary><pre>{JSON.stringify(selected.task.result, null, 2)}</pre></details>
          <details><summary>Execution logs</summary><pre>{JSON.stringify(selected.events, null, 2)}</pre></details>
          <details><summary>Attempts</summary><pre>{JSON.stringify(selected.attempts, null, 2)}</pre></details>
        </section>}
      </>}
      {page === "Workers" && <section className="panel"><h2>Worker registry</h2><div className="data-table"><table>
        <thead><tr><th>Worker ID</th><th>Status</th><th>CPU</th><th>Memory</th><th>Current tasks</th><th>Free slots</th><th>Last heartbeat</th><th>Uptime</th></tr></thead>
        <tbody>{workers.map(w => <tr key={w.id}><td className="mono">{w.id}</td><td>{w.status}</td><td>{number(w.cpu, 1)}%</td><td>{number(w.memory, 1)}%</td><td>{w.active}</td><td>{w.available_slots}</td><td>{new Date(w.last_heartbeat).toLocaleString()}</td><td>{number(w.uptime_seconds)} s</td></tr>)}</tbody>
      </table>{!workers.length && <p className="empty">No workers have registered.</p>}</div></section>}
      {page === "Auto-scaling" && <>
        <div className="tiles">{[["Active workers", stats.active_workers], ["Last desired count", stats.desired_workers], ["Queue depth", stats.queue_depth]].map(([label, value]) => <section key={String(label)} className="panel tile"><h2>{label}</h2><strong>{number(value as number | undefined)}</strong></section>)}</div>
        <section className="panel"><h2>Scaling policy</h2>
          {stats.scaling_policy ? <p>Worker range {stats.scaling_policy.min_workers}–{stats.scaling_policy.max_workers} ·
            Backlog target {stats.scaling_policy.target_backlog} · CPU threshold {stats.scaling_policy.high_cpu_percent}% ·
            Cooldown {stats.scaling_policy.cooldown_seconds} s</p> : <p>Waiting for controller configuration.</p>}
        </section>
        <div className="charts"><Chart title="Active worker count" data={samples} series="workers" /><Chart title="Desired replicas" data={samples} series="replicas" /></div>
        <section className="panel"><h2>Scaling history</h2><div className="data-table"><table><thead><tr><th>Time</th><th>Previous</th><th>Desired</th><th>Reason</th></tr></thead>
          <tbody>{scaling.map(e => <tr key={e.id}><td>{new Date(e.created_at).toLocaleString()}</td><td>{e.previous_replicas}</td><td>{e.desired_replicas}</td><td>{e.reason}</td></tr>)}</tbody>
        </table>{!scaling.length && <p className="empty">No scaling actions recorded.</p>}</div></section>
      </>}
      {page === "Monitoring" && <div className="charts">
        <Chart title="Tasks completed per minute" data={samples} series="throughput" /><Chart title="Average task duration (ms)" data={samples} series="latency" />
        <Chart title="Terminal failure rate (%)" data={samples} series="failure" /><Chart title="Queue depth" data={samples} series="queue" />
        <Chart title="Mean worker CPU (%)" data={samples} series="cpu" /><Chart title="Mean worker memory (%)" data={samples} series="memory" />
        <Chart title="Active workers" data={samples} series="workers" />
      </div>}
    </main>
  </div>;
}
