// Remote agents (`name@node` over a peer link) in the Gateway web console's pane module:
// roster rows, unreachable presence, DMs, thread membership, posts, mentions and the agent
// session's explicit node. Fixtures are shaped exactly like the Gateway's REST responses
// (`GET /api/v1/members`, `/threads`, `/dms/:name/history`, `/links`, error bodies).
import type { PropsWithChildren } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, fireEvent, render, renderHook, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { useIdentityStore } from "@app/identity";
import { AppProviders } from "@app/providers";
import type { MemberRow, ThreadRow } from "@shared/readView";
import { qk } from "@shared/queryKeys";
import type { SendTarget } from "@shared/types";

import { AdminView } from "./AdminView";
import { Composer, extractMentions } from "./Composer";
import { MembersContext } from "./ContextViews";
import { LiveChannelPane } from "./ConversationPane";
import { PaneHead } from "./PaneHead";
import { Thread } from "./Thread";
import { observeLegacySessionUrl, observeSessionUrl, useAgentSession, type AguiEventSource } from "./aguiConversation";
import {
  useAddThreadMember,
  useAgentFacts,
  useAgentSessionView,
  useChannelView,
  useDmView,
  useRemoveThreadMember,
  useRoster,
  useThreadCandidates,
  type MemberItem,
} from "./liveData";
import { historyRowsToPaneMessages, reconcileOptimistic, useGatewayMessageHistory } from "./messageHistory";
import { GatewayRequestError, normalizePresence, parseQualifiedName } from "./remoteMember";

// ── API-shaped fixtures ──────────────────────────────────────────────────────

const LOCAL_BEN: MemberRow = {
  name: "ben",
  sessionId: "s_ben",
  agentId: "a_ben",
  agent: "claude",
  kind: "agent",
  tier: "agent",
  presence: "online",
};

/** `canonical.ts` projection of a linked peer's agent. */
const remoteClaude = (presence = "online"): MemberRow => ({
  name: "claude@box2",
  sessionId: "s_remote",
  agentId: "a_claude",
  agent: "claude",
  kind: "trusted.agent",
  tier: "agent",
  presence,
  remote: true,
  node: "box2",
  remoteName: "claude",
});

const OPERATOR = {
  name: "owner",
  sessionId: "s_owner",
  kind: "human",
  role: "operator",
  tier: "admin",
  project: "default",
  presence: "online",
};

const PEER_UNREACHABLE = {
  error: {
    code: "peer_unreachable",
    message: "peer node box2 is unreachable; message not delivered",
  },
};

const json = (body: unknown, status = 200) =>
  Promise.resolve(new Response(JSON.stringify(body), { status }));

function wrapperFor(client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } })) {
  return function Wrapper({ children }: PropsWithChildren) {
    return <QueryClientProvider client={client}>{children}</QueryClientProvider>;
  };
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  window.localStorage.clear();
  useIdentityStore.setState({ name: null });
});

// ── helpers ──────────────────────────────────────────────────────────────────

describe("qualified names", () => {
  it("parses name@node with the Gateway's node rule and leaves local names alone", () => {
    expect(parseQualifiedName("claude@box2")).toEqual({ name: "claude", node: "box2" });
    expect(parseQualifiedName("ben")).toBeNull();
    expect(parseQualifiedName("@box2")).toBeNull();
    expect(parseQualifiedName("claude@Box 2")).toBeNull();
  });
});

// ── presence ─────────────────────────────────────────────────────────────────

describe("presence mapping matches the Gateway", () => {
  it("shows any present runtime status as present, never offline", () => {
    // `canonicalPresence` passes runtime status through; only empty/stopped/offline are offline.
    expect(["online", "active", "idle", "Online", " ACTIVE "].map(normalizePresence))
      .toEqual(["online", "online", "online", "online", "online"]);
    expect(["busy", "needs_setup", "not_responding", "unreachable"].map(normalizePresence))
      .toEqual(["busy", "needs_setup", "not_responding", "unreachable"]);
    expect([undefined, "", "offline", "stopped"].map(normalizePresence))
      .toEqual(["offline", "offline", "offline", "offline"]);
  });

  it("renders local and remote mailbox-style members online when the API says they are present", async () => {
    const rows: MemberRow[] = [
      { name: "local-mailbox", sessionId: "s_lm", agentId: "a_lm", agent: "other", kind: "agent", presence: "active" },
      { ...remoteClaude("idle"), name: "test-mailbox@echo-fixture-086fd71d", agentId: "a_tm",
        node: "echo-fixture-086fd71d", remoteName: "test-mailbox" },
      { ...remoteClaude("online"), name: "echo@echo-fixture-086fd71d", agentId: "a_echo",
        node: "echo-fixture-086fd71d", remoteName: "echo" },
    ];
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL) =>
      String(input).includes("/api/v1/threads") ? json([]) : json(rows)));
    const { result } = renderHook(() => useRoster(), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current.members).toHaveLength(3));
    expect(result.current.members.map((m) => [m.name, m.presence])).toEqual([
      ["local-mailbox", "online"],
      ["echo@echo-fixture-086fd71d", "online"],
      ["test-mailbox@echo-fixture-086fd71d", "online"],
    ]);
  });
});

// ── roster ───────────────────────────────────────────────────────────────────

describe("roster with remote agents", () => {
  it("keeps remote fields, keeps unreachable distinct, and lists local members first", async () => {
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/api/v1/threads")) return json([]);
      return json([remoteClaude("unreachable"), LOCAL_BEN]);
    }));
    const { result } = renderHook(() => useRoster(), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current.members).toHaveLength(2));
    expect(result.current.members.map((m) => m.name)).toEqual(["ben", "claude@box2"]);
    expect(result.current.members[1]).toMatchObject({
      presence: "unreachable",
      node: "box2",
      agentId: "a_claude",
      kind: "trusted.agent",
      state: "unreachable · link to box2 is down",
    });
    expect(result.current.members[0]).not.toHaveProperty("node");
  });

  it("keeps a remote thread member whose link was removed so it can still be removed", async () => {
    const thread: ThreadRow = { threadId: "t_1", name: "remote", members: ["ben", "claude@box2", "old@gone"] };
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL) =>
      String(input).includes("/api/v1/threads") ? json([thread]) : json([LOCAL_BEN, remoteClaude()])));
    const { result } = renderHook(() => useRoster("remote"), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current.members).toHaveLength(3));
    expect(result.current.members.map((m) => [m.name, m.node])).toEqual([
      ["ben", undefined],
      ["claude@box2", "box2"],
      ["old@gone", "gone"],
    ]);
    expect(result.current.members[2]?.state).toBe("offline · no link to gone");
  });

  it("offers remote agents as add-member candidates with node and reachability", async () => {
    const thread: ThreadRow = { threadId: "t_1", name: "remote", members: ["ben"] };
    const offline = { ...remoteClaude("unreachable"), name: "codex@box3", agentId: "a_codex", node: "box3", remoteName: "codex" };
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL) =>
      String(input).includes("/api/v1/threads") ? json([thread]) : json([offline, LOCAL_BEN, remoteClaude()])));
    const { result } = renderHook(() => useThreadCandidates("remote"), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current).toHaveLength(2));
    expect(result.current).toEqual([
      { name: "claude@box2", node: "box2" },
      { name: "codex@box3", node: "box3", unreachable: true },
    ]);
  });

  it("adds the node to the agent facts", async () => {
    vi.stubGlobal("fetch", vi.fn(() => json([remoteClaude()])));
    const { result } = renderHook(() => useAgentFacts("a_claude"), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current.found).toBe(true));
    expect(result.current.facts).toContainEqual({ dt: "Node", dd: "box2 (remote)" });
  });
});

describe("long names stay readable", () => {
  const LONG_NODE = "echo-fixture-086fd71d-with-a-very-long-node-suffix";
  const LONG_AGENT = `a-really-long-agent-name-for-the-narrow-panel@${LONG_NODE}`;

  it("gives the member name layout priority and truncates the node badge first", () => {
    render(
      <div style={{ width: 160 }}>
        <MembersContext
          members={[{ glyph: "A", presence: "online", name: LONG_AGENT, state: "online", agentId: "a_1",
            kind: "trusted.agent", node: LONG_NODE }]}
        />
      </div>,
    );
    const name = screen.getByText(LONG_AGENT);
    expect(name).toHaveAttribute("data-member-name");
    expect(name).toHaveAttribute("title", LONG_AGENT);
    // Name: natural width, shrinks last. Badge: heavy shrink weight, capped, inner text truncates.
    expect(name.className).toContain("flex-[0_1_auto]");
    expect(name.className).not.toContain("flex-1");
    const badge = screen.getByLabelText(`remote, node ${LONG_NODE}`);
    expect(badge.className).toContain("shrink-[100]");
    expect(badge.className).toContain("max-w-[60%]");
    expect(badge.className).not.toContain("shrink-0");
    expect(badge.querySelector(".truncate")).toHaveTextContent(LONG_NODE);
    expect(badge).toHaveAttribute("title", `Remote: ${LONG_AGENT}`);
  });

  it("keeps names first in the add picker, composer mentions, thread author line, admin and header", async () => {
    render(
      <>
        <Thread
          items={[{ id: "m1", who: LONG_AGENT, node: LONG_NODE, glyph: "A", chip: "agent",
            blocks: [{ b: "p", runs: [{ t: "text", v: "hello" }] }] }]}
          textRenderer="inline"
        />
        <AdminView agents={[{ name: LONG_AGENT, presence: "online", harness: "claude", tier: "agent",
          status: "online", node: LONG_NODE }]} />
        <Composer placeholder="Message" label="Message" onSend={vi.fn()}
          mentionCandidates={[{ name: LONG_AGENT, node: LONG_NODE }]} />
      </>,
    );
    const editor = screen.getByRole("textbox", { name: "Message" });
    editor.textContent = "@a-really";
    fireEvent.input(editor);
    const names = screen.getAllByText((_, el) =>
      !!el?.hasAttribute("data-member-name") && (el.textContent ?? "").includes(LONG_AGENT));
    // Thread author, admin row (+ header inside AdminView is "Agents"), mention option.
    expect(names.length).toBeGreaterThanOrEqual(3);
    for (const el of names) expect(el.className).toContain("flex-[0_1_auto]");
    for (const badge of screen.getAllByLabelText(`remote, node ${LONG_NODE}`)) {
      expect(badge.className).toContain("shrink-[100]");
      expect(badge).toHaveAttribute("title", `Remote: ${LONG_AGENT}`);
    }

    render(<PaneHead title={LONG_AGENT} remoteNode={LONG_NODE} presence="online" />);
    const heading = screen.getByRole("heading", { name: LONG_AGENT });
    expect(heading.className).toContain("flex-[0_1_auto]");
    expect(heading).toHaveAttribute("title", LONG_AGENT);
  });
});

describe("MembersContext with remote rows", () => {
  const rows: MemberItem[] = [
    { glyph: "B", presence: "online", name: "ben", state: "online", agentId: "a_ben", kind: "agent" },
    {
      glyph: "C",
      presence: "unreachable",
      name: "claude@box2",
      state: "unreachable · link to box2 is down",
      agentId: "a_claude",
      kind: "trusted.agent",
      node: "box2",
    },
    { glyph: "E", presence: "online", name: "owner", state: "online", agentId: "a_owner", kind: "human" },
  ];

  it("shows the node badge and a labelled unreachable state, and refuses removal with the reason", () => {
    const onRemove = vi.fn();
    render(<MembersContext members={rows} onRemove={onRemove} />);
    expect(screen.getByLabelText("remote, node box2")).toBeInTheDocument();
    const mark = screen.getByRole("img", { name: "Unreachable" });
    expect(mark.getAttribute("title")).toContain("the link to box2 is down");
    const remove = screen.getByRole("button", { name: "Remove claude@box2" });
    expect(remove).toBeDisabled();
    expect(remove.getAttribute("title")).toContain("Nothing is queued");
    fireEvent.click(screen.getByRole("button", { name: "Remove ben" }));
    expect(onRemove).toHaveBeenCalledWith("ben");
  });

  it("opens a DM from an agent row (local or remote), never from a human row", () => {
    const onMessage = vi.fn();
    render(<MembersContext members={rows} onMessage={onMessage} />);
    fireEvent.click(screen.getByRole("button", { name: "Message claude@box2" }));
    expect(onMessage).toHaveBeenCalledWith(expect.objectContaining({ agentId: "a_claude" }));
    expect(screen.getByRole("button", { name: "Message ben" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Message owner" })).not.toBeInTheDocument();
  });

  it("surfaces a failed removal with the Gateway's message", async () => {
    const onRemove = vi.fn().mockRejectedValue(
      new GatewayRequestError("peer node box2 is currently unreachable; not delivered", 503, "peer_unreachable"),
    );
    render(<MembersContext members={[{ ...rows[1]!, presence: "online" }]} onRemove={onRemove} />);
    fireEvent.click(screen.getByRole("button", { name: "Remove claude@box2" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("peer node box2 is currently unreachable");
  });
});

// ── thread membership mutations ──────────────────────────────────────────────

describe("thread membership with name@node", () => {
  it("adds a remote agent by its qualified name and patches the thread row", async () => {
    const calls: Array<{ url: string; method?: string; body?: unknown }> = [];
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      calls.push({ url: String(input), method: init?.method, body: init?.body ? JSON.parse(String(init.body)) : undefined });
      return json(null, 201);
    }));
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    client.setQueryData<ThreadRow[]>(qk.threads(), [{ threadId: "t_1", name: "remote", members: ["owner"] }]);
    const { result } = renderHook(() => useAddThreadMember(), { wrapper: wrapperFor(client) });
    await act(async () => {
      await result.current.mutateAsync({ thread: "remote", member: "claude@box2" });
    });
    expect(calls).toEqual([{
      url: "/api/v1/threads/remote/members",
      method: "POST",
      body: { member: "claude@box2" },
    }]);
    expect(client.getQueryData<ThreadRow[]>(qk.threads())?.[0]?.members).toEqual(["owner", "claude@box2"]);
  });

  it("keeps the Gateway's code and message when the add is refused", async () => {
    vi.stubGlobal("fetch", vi.fn(() => json({
      error: { code: "peer_unreachable", message: "peer node box2 is currently unreachable; not delivered" },
    }, 503)));
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    // The server may have stored the member despite the error, so the list is re-read.
    const invalidate = vi.spyOn(client, "invalidateQueries");
    const { result } = renderHook(() => useAddThreadMember(), { wrapper: wrapperFor(client) });
    let caught: unknown;
    await act(async () => {
      await result.current.mutateAsync({ thread: "remote", member: "claude@box2" }).catch((e) => { caught = e; });
    });
    expect(caught).toBeInstanceOf(GatewayRequestError);
    await waitFor(() => expect(invalidate).toHaveBeenCalledWith({ queryKey: qk.threads() }));
    expect(invalidate).toHaveBeenCalledWith({ queryKey: qk.members("all") });
    expect(caught).toMatchObject({
      status: 503,
      code: "peer_unreachable",
      message: "peer node box2 is currently unreachable; not delivered",
    });
  });

  it("removes a remote agent at the encoded qualified-name path", async () => {
    const urls: string[] = [];
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      urls.push(`${init?.method} ${String(input)}`);
      return json({ ok: true });
    }));
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    client.setQueryData<ThreadRow[]>(qk.threads(), [{ threadId: "t_1", name: "remote", members: ["owner", "claude@box2"] }]);
    const { result } = renderHook(() => useRemoveThreadMember(), { wrapper: wrapperFor(client) });
    await act(async () => {
      await result.current.mutateAsync({ thread: "remote", member: "claude@box2" });
    });
    expect(urls).toEqual(["DELETE /api/v1/threads/remote/members/claude%40box2"]);
    expect(client.getQueryData<ThreadRow[]>(qk.threads())?.[0]?.members).toEqual(["owner"]);
  });

  it("shows add errors inline and keeps the picker usable; unreachable candidates are disabled", async () => {
    const onAdd = vi.fn().mockRejectedValue(new Error("thread member add failed"));
    render(
      <MembersContext
        members={[]}
        candidates={[{ name: "claude@box2", node: "box2" }, { name: "codex@box3", node: "box3", unreachable: true }]}
        onAdd={onAdd}
      />,
    );
    const trigger = screen.getByRole("button", { name: "Add member" });
    fireEvent.pointerDown(trigger, { button: 0, ctrlKey: false });
    const menu = await screen.findByRole("menu");
    const unreachable = within(menu).getByRole("menuitem", { name: /codex@box3/ });
    expect(unreachable).toHaveAttribute("data-disabled");
    expect(unreachable.getAttribute("title")).toContain("the link to box3 is down");
    fireEvent.click(within(menu).getByRole("menuitem", { name: /claude@box2/ }));
    expect(onAdd).toHaveBeenCalledWith("claude@box2");
    expect(await screen.findByRole("alert")).toHaveTextContent("thread member add failed");
    expect(screen.getByRole("button", { name: "Add member" })).toBeEnabled();
  });
});

// ── DM with a remote agent ───────────────────────────────────────────────────

function RemoteDm({ agent }: { agent: string }) {
  const view = useDmView(agent);
  return <LiveChannelPane view={view} thread={agent} />;
}

function dmFetch(options: {
  presence?: string;
  history?: unknown[];
  post?: (body: { to: SendTarget; body: string; mention: string[] }) => Promise<Response>;
  requests?: string[];
}) {
  return vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    options.requests?.push(url);
    if (url.includes("/api/v1/whoami")) return json(OPERATOR);
    if (url.includes("/api/v1/members")) return json([LOCAL_BEN, remoteClaude(options.presence)]);
    if (url.includes("/api/v1/threads")) return json([]);
    if (init?.method === "POST" && url === "/api/v1/messages") {
      return options.post!(JSON.parse(String(init.body)));
    }
    if (url.includes("/history") && !url.includes("after=")) return json(options.history ?? []);
    return new Promise<Response>(() => {});
  });
}

describe("DM with a remote agent", () => {
  it("loads history by name@node, shows replies with the node, and sends to the remote target", async () => {
    const requests: string[] = [];
    const posts: Array<{ to: SendTarget; body: string }> = [];
    vi.stubGlobal("fetch", dmFetch({
      requests,
      history: [
        { messageId: "dm_out_1", from: "owner", fromKind: "human", when: 1_700_000_000_000, body: "hi there",
          cursor: { createdAt: 1_700_000_000_000, rowid: 0, opaque: "c1" } },
        { messageId: "dm_in_1", from: "claude@box2", fromKind: "agent", when: 1_700_000_001_000, body: "hello from box2",
          cursor: { createdAt: 1_700_000_001_000, rowid: 0, opaque: "c2" } },
      ],
      post: (body) => {
        posts.push(body);
        return json({ messageId: "dm_out_2" }, 201);
      },
    }));

    render(<AppProviders><RemoteDm agent="a_claude" /></AppProviders>);

    const head = await screen.findByRole("heading", { name: "claude@box2" });
    expect(head.parentElement).toHaveTextContent("remote · box2");
    const log = await screen.findByRole("log");
    const reply = (await within(log).findByText("hello from box2")).closest("article")!;
    expect(within(reply).getByText("claude@box2")).toBeInTheDocument();
    expect(within(reply).getByLabelText("remote, node box2")).toBeInTheDocument();
    await waitFor(() => expect(requests).toContain("/api/v1/dms/claude%40box2/history?limit=100"));
    expect(requests.some((u) => u.includes("/api/v1/dms/claude%40box2/history?limit=100&after=c2"))).toBe(true);

    const editor = screen.getByRole("textbox", { name: "Message claude@box2" });
    editor.textContent = "ping";
    fireEvent.click(screen.getByRole("button", { name: "Send" }));
    await waitFor(() => expect(posts).toHaveLength(1));
    expect(posts[0]).toMatchObject({
      to: { verb: "dm", name: "claude@box2", agentId: "a_claude" },
      body: "ping",
      mention: [],
    });
  });

  it("disables the composer with the reason while the remote agent is unreachable", async () => {
    const post = vi.fn();
    vi.stubGlobal("fetch", dmFetch({ presence: "unreachable", post }));
    render(<AppProviders><RemoteDm agent="a_claude" /></AppProviders>);

    expect(await screen.findByText(/claude@box2 is unreachable: the link to box2 is down/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Send" })).toBeDisabled();
    expect(screen.getByRole("img", { name: "Unreachable" })).toBeInTheDocument();
    const editor = screen.getByRole("textbox", { name: "Message claude@box2" });
    expect(editor).toHaveAttribute("contenteditable", "false");
    expect(editor).toHaveAttribute("aria-readonly", "true");
    editor.textContent = "draft kept";
    const enter = fireEvent.keyDown(editor, { key: "Enter" });
    expect(enter).toBe(false); // Enter is swallowed: no newline, no send
    expect(post).not.toHaveBeenCalled();
    expect(editor.textContent).toBe("draft kept");
  });

  it("rolls back the optimistic bubble and shows the Gateway message when delivery is refused (503)", async () => {
    vi.stubGlobal("fetch", dmFetch({ post: () => json(PEER_UNREACHABLE, 503) }));
    render(<AppProviders><RemoteDm agent="a_claude" /></AppProviders>);

    const editor = await screen.findByRole("textbox", { name: "Message claude@box2" });
    await screen.findByRole("heading", { name: "claude@box2" });
    editor.textContent = "while the link drops";
    fireEvent.click(screen.getByRole("button", { name: "Send" }));

    expect(await screen.findByText("peer node box2 is unreachable; message not delivered")).toBeInTheDocument();
    const log = screen.getByRole("log");
    expect(within(log).queryByText("while the link drops")).not.toBeInTheDocument();
    // The composer gives the text back so the operator can retry.
    expect(editor.textContent).toBe("while the link drops");
  });
});

describe("message history send failures", () => {
  it("keeps the error code from the JSON body and removes the optimistic row", async () => {
    vi.stubGlobal("fetch", vi.fn((_input: RequestInfo | URL, init?: RequestInit) =>
      init?.method === "POST" ? json(PEER_UNREACHABLE, 503) : new Promise<Response>(() => {})));
    const load = vi.fn().mockResolvedValueOnce([]).mockReturnValue(new Promise(() => {}));
    const { result } = renderHook(() => useGatewayMessageHistory({
      conversationId: "dm:claude@box2",
      target: { verb: "dm", name: "claude@box2", agentId: "a_claude" },
      you: { who: "owner", glyph: "E" },
      loadHistory: load,
    }));
    let caught: unknown;
    await act(async () => {
      await result.current.send("hello").catch((e) => { caught = e; });
    });
    expect(caught).toMatchObject({ status: 503, code: "peer_unreachable" });
    expect(result.current.messages).toEqual([]);
  });

  it("shows a sent remote DM once when the committed row arrives before the POST returns", async () => {
    let resolveTail!: (rows: unknown[]) => void;
    let resolvePost!: (ack: { messageId: string }) => void;
    const load = vi.fn()
      .mockResolvedValueOnce([])
      .mockReturnValueOnce(new Promise((resolve) => { resolveTail = resolve; }))
      .mockReturnValue(new Promise(() => {}));
    const post = vi.fn(() => new Promise<{ messageId: string }>((resolve) => { resolvePost = resolve; }));
    const { result } = renderHook(() => useGatewayMessageHistory({
      conversationId: "dm:test-agent@peer-b",
      target: { verb: "dm", name: "test-agent@peer-b", agentId: "a_test" },
      you: { who: "owner", glyph: "E" },
      loadHistory: load,
      postMessage: post,
    }));
    await waitFor(() => expect(load).toHaveBeenCalledTimes(2));

    let sending!: Promise<void>;
    act(() => { sending = result.current.send("ping"); });
    await act(async () => {
      resolveTail([{ messageId: "m_peer_1", from: "owner", fromKind: "human", when: 2, body: "ping",
        cursor: { createdAt: 2, rowid: 0, opaque: "c2" } }]);
    });
    await act(async () => {
      resolvePost({ messageId: "m_peer_1" });
      await sending;
    });
    expect(result.current.messages.map((m) => m.id)).toEqual(["m_peer_1"]);
  });

  it("reconciles an optimistic row by renaming it or dropping it if the committed row exists", () => {
    const you = { who: "owner", glyph: "E", chip: "you" as const, isYou: true, blocks: [] };
    expect(reconcileOptimistic([{ id: "web:1", ...you }], "web:1", "m_1").map((r) => r.id)).toEqual(["m_1"]);
    expect(reconcileOptimistic([{ id: "web:1", ...you }, { id: "m_1", ...you }], "web:1", "m_1").map((r) => r.id))
      .toEqual(["m_1"]);
  });

  it("marks remote authors with their node", () => {
    const [mine, theirs] = historyRowsToPaneMessages([
      { messageId: "m1", from: "owner", body: "a" },
      { messageId: "m2", from: "claude@box2", fromKind: "agent", body: "b" },
    ], { who: "owner", glyph: "E" });
    expect(mine).not.toHaveProperty("node");
    expect(theirs).toMatchObject({ who: "claude@box2", node: "box2", chip: "agent" });
  });
});

// ── threads: posts, shared indicator, mentions ───────────────────────────────

describe("shared threads", () => {
  it("renders a node pill on posts by name@node authors", () => {
    render(
      <Thread
        items={[
          { id: "m1", who: "claude@box2", node: "box2", glyph: "C", chip: "agent", blocks: [{ b: "p", runs: [{ t: "text", v: "on it" }] }] },
          { id: "m2", who: "ben", glyph: "B", chip: "agent", blocks: [{ b: "p", runs: [{ t: "text", v: "local" }] }] },
        ]}
        textRenderer="inline"
      />,
    );
    const remote = screen.getByText("on it").closest("article")!;
    expect(within(remote).getByLabelText("remote, node box2")).toBeInTheDocument();
    const local = screen.getByText("local").closest("article")!;
    expect(within(local).queryByLabelText(/remote, node/)).not.toBeInTheDocument();
  });

  it("marks a channel shared on a peer link, from /links and /links/:node/threads", async () => {
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/api/v1/links") {
        return json({ node: "desk", links: [
          { node: "box2", status: "connected" },
          { node: "box3", status: "disconnected" },
        ] });
      }
      if (url === "/api/v1/links/box2/threads") {
        return json({ node: "box2", threads: [{ threadName: "remote", node: "box2", threadId: "t_1", remoteThreadId: "t_9", createdAt: 1 }] });
      }
      if (url === "/api/v1/links/box3/threads") {
        return json({ node: "box3", threads: [{ threadName: "remote", node: "box3", threadId: "t_1", createdAt: 1 }] });
      }
      if (url.includes("/api/v1/threads")) return json([{ threadId: "t_1", name: "remote", members: ["owner", "claude@box2"] }]);
      return json([LOCAL_BEN, remoteClaude()]);
    }));
    const { result } = renderHook(() => useChannelView("remote"), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current.sharedWith).toHaveLength(2));
    expect(result.current.sharedWith).toEqual([
      { node: "box2", unreachable: false },
      { node: "box3", unreachable: true },
    ]);

    render(<PaneHead title="remote" glyph="#" sharedWith={result.current.sharedWith} />);
    expect(screen.getByLabelText("shared with node box2")).toBeInTheDocument();
    expect(screen.getByLabelText("shared with node box3, unreachable").getAttribute("title"))
      .toContain("the link is down");
  });

  it("shows no shared indicator when the Gateway has no peer links", async () => {
    vi.stubGlobal("fetch", vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/api/v1/links") return json({ error: { code: "service_unavailable", message: "no peer links" } }, 503);
      if (url.includes("/api/v1/threads")) return json([{ name: "local", members: ["ben"] }]);
      return json([LOCAL_BEN]);
    }));
    const { result } = renderHook(() => useChannelView("local"), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current.faces).toHaveLength(1));
    expect(result.current.sharedWith).toBeUndefined();
  });
});

describe("composer mentions", () => {
  const candidates = [{ name: "ben" }, { name: "claude@box2", node: "box2" }];

  it("autocompletes name@node after @ and sends the mention", async () => {
    const onSend = vi.fn().mockResolvedValue(undefined);
    render(<Composer placeholder="Message #remote" label="Message #remote" onSend={onSend} mentionCandidates={candidates} />);
    const editor = screen.getByRole("textbox", { name: "Message #remote" });
    editor.textContent = "can you look @cl";
    fireEvent.input(editor);
    const list = screen.getByRole("listbox", { name: "Mention a member" });
    const option = within(list).getByRole("option", { name: /@claude@box2/ });
    expect(within(option).getByLabelText("remote, node box2")).toBeInTheDocument();
    fireEvent.keyDown(editor, { key: "Enter" });
    // A non-breaking gap: a plain trailing space collapses in a contenteditable and the next
    // typed character would glue onto the mention ("@claude@box2x").
    expect(editor.textContent).toBe("can you look @claude@box2\u00a0");
    expect(screen.queryByRole("listbox")).not.toBeInTheDocument();

    editor.textContent += "please";
    fireEvent.input(editor);
    fireEvent.keyDown(editor, { key: "Enter" });
    await waitFor(() => expect(onSend).toHaveBeenCalledTimes(1));
    expect(onSend).toHaveBeenCalledWith("can you look @claude@box2 please", { mention: ["claude@box2"] });
  });

  it("inserts the gap when the mention is picked with the mouse, and mentions at the end of the text count", async () => {
    const onSend = vi.fn().mockResolvedValue(undefined);
    render(<Composer placeholder="Message" label="Message" onSend={onSend} mentionCandidates={candidates} />);
    const editor = screen.getByRole("textbox", { name: "Message" });
    editor.textContent = "hi @cl";
    fireEvent.input(editor);
    fireEvent.mouseDown(screen.getByRole("option", { name: /@claude@box2/ }));
    expect(editor.textContent).toBe("hi @claude@box2\u00a0");
    fireEvent.keyDown(editor, { key: "Enter" });
    await waitFor(() => expect(onSend).toHaveBeenCalledTimes(1));
    expect(onSend).toHaveBeenCalledWith("hi @claude@box2", { mention: ["claude@box2"] });
  });

  it("matches local names and closes on Escape", () => {
    render(<Composer placeholder="Message" label="Message" onSend={vi.fn()} mentionCandidates={candidates} />);
    const editor = screen.getByRole("textbox", { name: "Message" });
    editor.textContent = "@b";
    fireEvent.input(editor);
    expect(screen.getAllByRole("option").map((o) => o.textContent)).toEqual(["@ben"]);
    fireEvent.keyDown(editor, { key: "Escape" });
    expect(screen.queryByRole("listbox")).not.toBeInTheDocument();
  });

  it("extracts only known members, preferring the qualified name", () => {
    expect(extractMentions("@claude@box2 and @ben, not @nobody", [{ name: "claude" }, ...candidates]))
      .toEqual(["claude@box2", "ben"]);
    expect(extractMentions("hi @test-agent@peer-b\u00a0ping", [{ name: "test-agent@peer-b", node: "peer-b" }]))
      .toEqual(["test-agent@peer-b"]);
    expect(extractMentions("hi @test-agent@peer-bping", [{ name: "test-agent@peer-b", node: "peer-b" }]))
      .toEqual([]);
    expect(extractMentions("mail ben@example", candidates)).toEqual([]);
  });
});

// ── admin table ──────────────────────────────────────────────────────────────

describe("AdminView with a remote agent", () => {
  it("shows the node and unreachable state, and leaves lifecycle actions to the home node", () => {
    render(
      <AdminView
        agents={[
          { name: "ben", presence: "online", harness: "claude", tier: "agent", status: "online" },
          { name: "claude@box2", presence: "unreachable", harness: "claude", tier: "agent",
            status: "unreachable · link to box2 is down", node: "box2" },
        ]}
      />,
    );
    const row = screen.getByText("managed on box2").closest("tr")!;
    expect(within(row).getByLabelText("remote, node box2")).toBeInTheDocument();
    expect(within(row).getByRole("img", { name: "Unreachable" })).toBeInTheDocument();
    expect(within(row).queryByRole("button", { name: /Kill/ })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Kill ben" })).toBeInTheDocument();
  });
});

// ── agent session: explicit node ─────────────────────────────────────────────

class FakeSource implements AguiEventSource {
  onmessage: ((ev: { data: string }) => void) | null = null;
  onerror: ((ev: unknown) => void) | null = null;
  close(): void {}
}

describe("remote agent session", () => {
  it("adds the explicit node to the observe URLs", () => {
    expect(observeSessionUrl("s_remote", undefined, "box2"))
      .toBe("/api/v1/agent-sessions/s_remote/events?view=agui&node=box2");
    expect(observeLegacySessionUrl("claude@box2", undefined, "box2"))
      .toBe("/api/agui/observe?session=claude%40box2&node=box2");
    expect(observeSessionUrl("s_ben")).toBe("/api/v1/agent-sessions/s_ben/events?view=agui");
  });

  it("observes and prompts the remote session with its node", async () => {
    const urls: string[] = [];
    const postPrompt = vi.fn().mockResolvedValue(undefined);
    function Harness() {
      const { send } = useAgentSession({
        name: "claude@box2",
        sessionId: "s_remote",
        agentId: "a_claude",
        node: "box2",
        openSource: (url) => {
          urls.push(url);
          return new FakeSource();
        },
        postPrompt,
      });
      return <button onClick={() => void send("hello agent")}>send</button>;
    }
    render(<Harness />);
    expect(urls[0]).toBe("/api/v1/agent-sessions/s_remote/events?view=agui&node=box2");
    fireEvent.click(screen.getByRole("button", { name: "send" }));
    await waitFor(() => expect(postPrompt).toHaveBeenCalledTimes(1));
    expect(postPrompt).toHaveBeenCalledWith("claude@box2", "hello agent", expect.any(String), { node: "box2" });
  });

  it("derives the node and the unreachable reason for the session header", async () => {
    vi.stubGlobal("fetch", vi.fn(() => json([remoteClaude("unreachable")])));
    const { result } = renderHook(() => useAgentSessionView("claude@box2", "s_remote"), { wrapper: wrapperFor() });
    await waitFor(() => expect(result.current.presence).toBe("unreachable"));
    expect(result.current).toMatchObject({
      remoteNode: "box2",
      agentId: "a_claude",
      topic: "remote · box2 · unreachable",
    });
    expect(result.current.composerDisabledReason).toContain("the link to box2 is down");
  });
});
