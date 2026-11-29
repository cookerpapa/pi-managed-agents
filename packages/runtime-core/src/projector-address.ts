const prefix = "pi-cloud-projector@";

export function projectorClientId(address: string): string {
  return prefix + Buffer.from(new URL(address).href).toString("base64url");
}

export function projectorAddress(client: string | undefined): string | undefined {
  if (!client?.startsWith(prefix)) return;
  const url = new URL(Buffer.from(client.slice(prefix.length), "base64url").toString());
  if (
    !["http:", "https:"].includes(url.protocol) ||
    url.username ||
    url.password ||
    url.pathname !== "/" ||
    url.search ||
    url.hash
  )
    throw new Error("Invalid internal Session Projector address");
  return url.href;
}
