// Guided scenarios: scripted input sequences played through the same worker API as
// a person's clicks. Each step fires at an exact virtual time (the sum of the runs
// before it), so a scenario is the same run at any speed. Targets such as "the
// leader" are read from the simulator's state at that moment, which is itself
// deterministic, so a scenario always produces the same input log.
//
// Seeds are pinned. The outcomes in `expect` were found by running these scripts
// (web/test/e2e.mjs asserts them on every run, in the browser and natively).

export function leaderOf(st, group) {
  for (const n of st.nodes) if (n.up) for (const g of n.groups || []) if (g.name === group && g.role === "leader") return n.id;
  return 0;
}
function followerOf(st, group, not) {
  for (const n of st.nodes) if (n.up && n.id !== not) for (const g of n.groups || []) if (g.name === group && g.role !== "leader") return n.id;
  for (const n of st.nodes) if (n.up && n.id !== not) return n.id;
  return 0;
}

export const SCENARIOS = [
  {
    id: "kill-leader",
    title: "Kill the leader mid-write",
    teaser: "Pull the plug on the leader while producers write with acks=all.",
    seed: "4", profile: "manual-3", plant: "", focus: "sim-data-0",
    expect: { passed: true },
    steps: [
      { at: 0, say: "Three brokers replicate partition <b>sim-data-0</b> with Raft. The crowned trunk is its <b>leader</b>; producers send it writes with <code>acks=all</code>, and it answers only once a majority has the batch on disk." },
      { at: 500, say: "Watch the dark core of each trunk grow: that is the <b>committed</b> log. Every committed record is on at least two of the three disks." },
      { at: 800, act: (st, m) => { m.victim = leaderOf(st, "sim-data-0"); return ["crash", { node: m.victim, mode: "power" }]; },
        say: (m) => `Power cut on <b>node ${m.victim}</b>, the leader. Its disk keeps what was synced and an arbitrary part of the rest. Producers stop hearing back and retry.` },
      { at: 1050, say: "The followers stop hearing heartbeats, time out and hold an <b>election</b>. A candidate needs a majority of votes, and a vote goes only to a log at least as up to date as the voter's." },
      { at: 1600, act: (st, m) => ["restart", { node: m.victim }],
        say: (m) => `<b>Node ${m.victim}</b> restarts on what its disk kept, rejoins as a follower and catches up from the new leader.` },
      { at: 2600, finish: true, say: "Every acknowledged write had reached a majority before it was acknowledged, so the new leader has it. The checker reads every log back and compares." },
    ],
  },
  {
    id: "ack-before-quorum",
    title: "Ack before quorum",
    teaser: "Plant a bug: the leader acknowledges alone. Cut it off and watch the checker catch a lost write.",
    seed: "1", profile: "manual-3", plant: "ack-before-quorum", focus: "sim-data-0", bug: true,
    expect: { passed: false, invariant: "1" },
    steps: [
      { at: 0, say: "This broker has a <b>planted bug</b>: a produce with <code>acks=all</code> is answered once the batch is on the <i>leader's</i> disk alone, without waiting for a majority." },
      { at: 600, act: (st, m) => { m.victim = leaderOf(st, "sim-data-0"); return ["partition", { nodes: [m.victim] }]; },
        say: (m) => `<b>Node ${m.victim}</b>, the leader, is cut off from the other two. Clients can still reach it, and with the bug it goes on acknowledging writes that no follower will ever see.` },
      { at: 950, say: "The majority side elects a new leader in a higher term and accepts new writes at the same offsets." },
      { at: 1400, act: () => ["heal"], say: (m) => `The network heals. <b>Node ${m.victim}</b> hears the higher term, steps down and <b>truncates</b> its log to match the new leader: the records it acknowledged alone are gone. Look at the log strips.` },
      { at: 2400, finish: true, say: "Now the checker compares what producers were told with what the final logs hold." },
    ],
  },
  {
    id: "stale-coordinator",
    title: "Cut off a leader with a stalled clock",
    teaser: "Freeze a coordinator's clock and isolate it. Without the read barrier it serves stale offsets.",
    seed: "1", profile: "manual-3", plant: "no-read-barrier", focus: "__consumer_offsets-0", bug: true,
    expect: { passed: false, invariant: "4" },
    steps: [
      { at: 0, say: "Consumer offsets live in their own Raft group, <b>__consumer_offsets-0</b>; its leader is the coordinator that answers commits and reads of committed offsets. This broker has a <b>planted bug</b>: it answers an offset read without first confirming it still leads (the read barrier is gone)." },
      { at: 600, act: (st, m) => { m.victim = leaderOf(st, "__consumer_offsets-0"); return ["stall_clock", { node: m.victim, ms: 1500 }]; },
        say: (m) => `<b>Node ${m.victim}</b>'s clock stops, as a paused virtual machine's would. It keeps handling messages, but every timer it has is frozen.` },
      { at: 600, act: (st, m) => ["partition", { nodes: [m.victim] }],
        say: (m) => `...and it is cut off. A healthy leader that hears no majority steps down after a timeout; with its clock stopped, <b>node ${m.victim}</b> still believes it leads.` },
      { at: 1100, say: "The other two elect a new coordinator, which acknowledges newer offset commits. Readers still reach the old one, which answers from its stale copy." },
      { at: 1800, act: () => ["heal"], say: "The network heals and the old coordinator learns it was deposed. Too late: readers were already told an offset older than one acknowledged before they asked." },
      { at: 2800, finish: true, say: "With the barrier in place (switch the bug off and replay) the same reads are refused instead. The checker judges every read against every acknowledged commit." },
    ],
  },
  {
    id: "lying-fsync",
    title: "A follower that lies about fsync",
    teaser: "Plant a bug: followers acknowledge before syncing. Crash two nodes and lose the unsynced tail.",
    seed: "1", profile: "manual-3", plant: "ack-before-sync", focus: "sim-data-0", bug: true,
    expect: { passed: false, invariant: "7" },
    steps: [
      { at: 0, say: "This broker has a <b>planted bug</b>: a follower tells the leader it has entries before it has synced them to disk. A majority 'has' a record that may exist only in memory." },
      { at: 800, act: (st, m) => { m.a = leaderOf(st, "sim-data-0"); return ["crash", { node: m.a, mode: "lose-unsynced" }]; },
        say: (m) => `The leader, <b>node ${m.a}</b>, crashes and loses every write it had not synced...` },
      { at: 800, act: (st, m) => { m.b = followerOf(st, "sim-data-0", m.a); return ["crash", { node: m.b, mode: "lose-unsynced" }]; },
        say: (m) => `...and so does <b>node ${m.b}</b>, a follower that had already told the leader those entries were safe.` },
      { at: 1300, act: (st, m) => ["restart", { node: m.a }], say: (m) => `Both restart on what their disks kept. <b>Node ${m.a}</b> first...` },
      { at: 1300, act: (st, m) => ["restart", { node: m.b }], say: (m) => `...then <b>node ${m.b}</b>. Each comes back behind the positions it acknowledged before the crash.` },
      { at: 2600, finish: true, say: "Invariant 7 says a restarted node is never behind a position it acknowledged. The checker watches every restart." },
    ],
  },
];
