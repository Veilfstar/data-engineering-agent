import { describe, expect, it } from "vitest";
import { POST } from "./route";

function submit(host: string, origin: string) {
  const request = new Request("http://localhost:8010/api/local-data/attribution-filter-values", {
    method: "POST", headers: { host, origin },
  });
  return POST(request, { params: Promise.resolve({ action: "attribution-filter-values" }) });
}

describe("local data route origin", () => {
  it("uses the browser-visible loopback host and still requires a session", async () => {
    expect((await submit("127.0.0.1:8010", "http://127.0.0.1:8010")).status).toBe(401);
    expect((await submit("localhost:8010", "http://localhost:8010")).status).toBe(401);
  });

  it("rejects origins from other hosts, aliases and ports", async () => {
    expect((await submit("127.0.0.1:8010", "http://localhost:8010")).status).toBe(403);
    expect((await submit("127.0.0.1:8010", "http://127.0.0.1:8011")).status).toBe(403);
    expect((await submit("example.invalid:8010", "http://example.invalid:8010")).status).toBe(403);
  });
});
