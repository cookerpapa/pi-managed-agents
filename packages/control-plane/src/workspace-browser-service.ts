import type { Database } from "@pi-cloud/database";
import type {
  SandboxControlListWorkspaceDirectoryRequest,
  SandboxControlListWorkspaceDirectoryResponse,
  SandboxControlReadWorkspaceFileRequest,
  SandboxControlReadWorkspaceFileResponse,
  WorkspaceDirectoryResource,
} from "@pi-cloud/protocol";
import { randomUUID } from "node:crypto";
import type { Kysely } from "kysely";

export interface TrustedWorkspaceBrowser {
  listWorkspaceDirectory(
    request: SandboxControlListWorkspaceDirectoryRequest,
    signal?: AbortSignal,
  ): Promise<SandboxControlListWorkspaceDirectoryResponse>;
  readWorkspaceFile(
    request: SandboxControlReadWorkspaceFileRequest,
    signal?: AbortSignal,
  ): Promise<SandboxControlReadWorkspaceFileResponse>;
}

export type WorkspaceBrowserServiceOptions = Readonly<{
  database: Kysely<Database>;
  browser: TrustedWorkspaceBrowser;
  idGenerator?: () => string;
}>;

export class WorkspaceBrowserError extends Error {
  readonly code: "not_found" | "unavailable" | "invalid_path" | "file_too_large";

  constructor(code: WorkspaceBrowserError["code"], message: string) {
    super(message);
    this.name = "WorkspaceBrowserError";
    this.code = code;
  }
}

function relativeRoot(directory: string) {
  const prefix = "/workspace";
  if (directory === prefix) return "";
  if (!directory.startsWith(`${prefix}/`)) {
    throw new WorkspaceBrowserError("unavailable", "Session Workspace root is invalid");
  }
  return directory.slice(prefix.length + 1);
}

function browserPath(value: string, allowEmpty: boolean): string {
  if (allowEmpty && value.length === 0) return "";
  if (
    value.length < 1 ||
    value.length > 4_096 ||
    value.startsWith("/") ||
    value.includes("\\") ||
    value.split("/").some((part) => part.length === 0 || part === "." || part === "..")
  ) {
    throw new WorkspaceBrowserError("invalid_path", "Workspace browser path is invalid");
  }
  return value;
}

export class WorkspaceBrowserService {
  readonly #database: Kysely<Database>;
  readonly #browser: TrustedWorkspaceBrowser;
  readonly #idGenerator: () => string;

  constructor(options: WorkspaceBrowserServiceOptions) {
    this.#database = options.database;
    this.#browser = options.browser;
    this.#idGenerator = options.idGenerator ?? randomUUID;
  }

  async directory(
    tenantId: string,
    sessionId: string,
    pathValue: string,
    actorUserId?: string,
  ): Promise<WorkspaceDirectoryResource> {
    const path = browserPath(pathValue, true);
    const session = await this.#session(tenantId, sessionId);
    const machine = this.#machine(session, actorUserId);
    return this.#list({
      tenantId,
      sessionId,
      workspaceId: session.workspaceId,
      ...(machine === undefined ? {} : { machine }),
      rootPath: machine === undefined ? relativeRoot(session.workingDirectory) : "",
      path,
    });
  }

  async workspaceDirectory(tenantId: string, workspaceId: string, pathValue: string) {
    const path = browserPath(pathValue, true);
    const target = await this.#database
      .selectFrom("workspaces")
      .select("id")
      .where("tenant_id", "=", tenantId)
      .where("id", "=", workspaceId)
      .where("workspace_kind", "=", "user")
      .where("deleted_at", "is", null)
      .executeTakeFirst();
    if (!target) throw new WorkspaceBrowserError("not_found", "Workspace was not found");
    return this.#list({ tenantId, workspaceId, path, rootPath: "" });
  }

  async #list(
    input: Omit<
      SandboxControlListWorkspaceDirectoryRequest,
      "requestId" | "type" | "toolBrokerProtocolVersion"
    >,
  ): Promise<WorkspaceDirectoryResource> {
    try {
      const { entries, truncated } = await this.#browser.listWorkspaceDirectory({
        ...input,
        toolBrokerProtocolVersion: 1,
        type: "workspace.list_directory",
        requestId: this.#idGenerator(),
      });
      return {
        ...(input.sessionId ? { sessionId: input.sessionId } : {}),
        workspaceId: input.workspaceId,
        path: input.path,
        entries,
        truncated,
      };
    } catch {
      throw new WorkspaceBrowserError("unavailable", "Workspace directory is unavailable");
    }
  }

  async file(
    tenantId: string,
    sessionId: string,
    pathValue: string,
    maximumBytes: number,
    actorUserId?: string,
  ): Promise<{ bytes: Uint8Array; sha256: string; executable: boolean }> {
    const path = browserPath(pathValue, false);
    if (
      !Number.isSafeInteger(maximumBytes) ||
      maximumBytes < 1 ||
      maximumBytes > 8 * 1_024 * 1_024
    ) {
      throw new WorkspaceBrowserError("file_too_large", "Workspace file size limit is invalid");
    }
    const session = await this.#session(tenantId, sessionId);
    const machine = this.#machine(session, actorUserId);
    let response: SandboxControlReadWorkspaceFileResponse;
    try {
      response = await this.#browser.readWorkspaceFile({
        toolBrokerProtocolVersion: 1,
        type: "workspace.read_file",
        requestId: this.#idGenerator(),
        tenantId,
        workspaceId: session.workspaceId,
        sessionId,
        ...(machine === undefined ? {} : { machine }),
        rootPath: machine === undefined ? relativeRoot(session.workingDirectory) : "",
        path,
        maximumBytes,
      });
    } catch {
      throw new WorkspaceBrowserError("unavailable", "Workspace file is unavailable");
    }
    return {
      bytes: Buffer.from(response.content, "base64"),
      sha256: response.sha256,
      executable: response.executable,
    };
  }

  #machine(
    session: {
      executionMode: string;
      workingDirectory: string;
      environmentId: string | null;
      ownerUserId: string | null;
    },
    actorUserId?: string,
  ) {
    if (session.executionMode !== "development_environment") return undefined;
    if (!session.environmentId || !session.ownerUserId || actorUserId !== session.ownerUserId)
      throw new WorkspaceBrowserError("unavailable", "Machine Workspace binding is unavailable");
    return {
      environmentId: session.environmentId,
      userId: session.ownerUserId,
      directory: session.workingDirectory,
    };
  }

  async #session(tenantId: string, sessionId: string) {
    const row = await this.#database
      .selectFrom("session_workspace_targets as session_row")
      .innerJoin("workspaces as workspace", (join) =>
        join
          .onRef("workspace.tenant_id", "=", "session_row.tenant_id")
          .onRef("workspace.id", "=", "session_row.workspace_id"),
      )
      .select([
        "session_row.workspace_id as workspaceId",
        "session_row.execution_mode as executionMode",
        "session_row.working_directory as workingDirectory",
        "session_row.development_environment_id as environmentId",
        "session_row.created_by_user_id as ownerUserId",
      ])
      .where("session_row.tenant_id", "=", tenantId)
      .where("session_row.id", "=", sessionId)
      .where("workspace.deleted_at", "is", null)
      .executeTakeFirst();
    if (row === undefined)
      throw new WorkspaceBrowserError("not_found", "Session Workspace was not found");
    if (!row.workingDirectory)
      throw new WorkspaceBrowserError("unavailable", "Choose a working directory before browsing");
    return row;
  }
}
