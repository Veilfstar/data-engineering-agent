import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { parseEnv } from "node:util";
import { getApiProxyTarget } from "../../../../lib/api-proxy";

export const runtime = "nodejs";
export const dynamic = "force-dynamic";

const routes: Record<string, { path: string; method: string }> = {
  datasets: { path: "/v1/contract-runner/datasets", method: "GET" },
  catalog: { path: "/v1/contract-runner/catalog", method: "GET" },
  profile: { path: "/v1/contract-runner/profile", method: "POST" },
  projects: { path: "/v1/contract-runner/projects", method: "GET" },
  submit: { path: "/v1/contract-runner/projects", method: "POST" },
  decision: { path: "/v1/contract-runner/project-action", method: "POST" },
  upload: { path: "/v1/contract-runner/datasets", method: "POST" },
  preflight: { path: "/v1/contract-runner/preflight", method: "POST" },
  attribution: { path: "/v1/contract-runner/attribution", method: "POST" },
  "attribution-periods": { path: "/v1/contract-runner/attribution/periods", method: "GET" },
  "attribution-scoped-periods": { path: "/v1/contract-runner/attribution/periods", method: "POST" },
  "attribution-filter-values": { path: "/v1/contract-runner/attribution/filter-values", method: "POST" },
  run: { path: "/v1/contract-runner/run", method: "POST" },
};

const loopbackHosts = new Set(["localhost", "127.0.0.1", "[::1]"]);

function matchesRequestOrigin(request: Request, url: URL) {
  const origin = request.headers.get("origin");
  const authority = request.headers.get("host");
  if (!authority || !loopbackHosts.has(url.hostname)) return origin === url.origin;
  // Next can normalize the hostname to localhost while retaining the browser's Host header.
  try {
    const visible = new URL(`${url.protocol}//${authority}`);
    return visible.host === authority.toLowerCase() && loopbackHosts.has(visible.hostname) &&
      visible.port === url.port && origin === visible.origin;
  } catch {
    return false;
  }
}

async function handle(request: Request, context: { params: Promise<{ action: string }> }) {
  const { action } = await context.params;
  if (!Object.hasOwn(routes, action)) return Response.json({ detail: "操作不存在" }, { status: 404 });
  const route = routes[action]!;
  if (request.method !== route.method) return new Response(null, { status: 405 });
  const url = new URL(request.url);
  if (request.method === "POST" && !matchesRequestOrigin(request, url)) {
    return Response.json({ detail: "请从本机工作台发起操作" }, { status: 403 });
  }
  const cookie = request.headers.get("cookie");
  if (!cookie) return Response.json({ detail: "请先登录" }, { status: 401 });
  try {
    const session = await fetch(`${getApiProxyTarget()}/api/v1/me`, {
      headers: { cookie }, cache: "no-store", signal: AbortSignal.timeout(5000),
    });
    if (!session.ok) return Response.json({ detail: "登录已失效" }, { status: session.status });
    const identity = (await session.json()).data?.user?.id;
    if (typeof identity !== "string" || !identity) return Response.json({ detail: "登录已失效" }, { status: 401 });
    const token = process.env.PLATFORM_API_TOKEN
      || parseEnv(await readFile(resolve(process.cwd(), "../../../.env"), "utf8")).PLATFORM_API_TOKEN;
    if (!token) return Response.json({ detail: "本机数据服务访问令牌未配置" }, { status: 503 });
    const headers: Record<string, string> = { Authorization: `Bearer ${token}`, "X-Workspace-Owner": identity };
    const contentType = request.headers.get("content-type");
    if (contentType) headers["Content-Type"] = contentType;
    const options: RequestInit & { duplex?: "half" } = {
      method: request.method, headers, cache: "no-store", signal: AbortSignal.timeout(120_000),
    };
    if (request.body) {
      options.body = request.body;
      options.duplex = "half";
    }
    const result = await fetch(`http://127.0.0.1:8011${route.path}${url.search}`, options);
    return new Response(result.body, {
      status: result.status, headers: { "Content-Type": result.headers.get("content-type") ?? "application/json", "Cache-Control": "no-store" },
    });
  } catch {
    return Response.json({ detail: "本机数据服务暂不可用" }, { status: 503 });
  }
}

export const GET = handle;
export const POST = handle;
