import { describe, expect, it } from "vitest";
import {
  parseCodeHostConnectionListResource,
  parseConnectCodeHostRequest,
  parseStartSourceControlIssueJobRequest,
  parseSourceControlWorkspaceCredentialRequest,
} from "../src/index.ts";

describe("source-control protocol", () => {
  it("rejects GitLab workspace credential provisioning", () => {
    expect(() =>
      parseConnectCodeHostRequest({
        provider: "gitlab",
        origin: "https://gitlab.example.com",
        accessToken: "test-environment-token",
      }),
    ).toThrow();
    expect(() =>
      parseSourceControlWorkspaceCredentialRequest({
        sourceControlProtocolVersion: 1,
        type: "source_control.workspace_credential_authorize",
        requestId: "10000000-0000-4000-8000-000000000001",
        tenantId: "tenant-1",
        workspaceId: "10000000-0000-4000-8000-000000000002",
        provider: "gitlab",
        origin: "https://gitlab.example.com",
        credentialMountPath: "/workspace",
        accessToken: "test-environment-token",
      }),
    ).toThrow();
  });
  it("carries a user credential into the Workspace credential boundary without cloning", () => {
    expect(
      parseSourceControlWorkspaceCredentialRequest({
        sourceControlProtocolVersion: 1,
        type: "source_control.workspace_credential_authorize",
        requestId: "10000000-0000-4000-8000-000000000001",
        tenantId: "tenant-1",
        workspaceId: "10000000-0000-4000-8000-000000000002",
        provider: "github",
        origin: "https://github.com",
        credentialMountPath: "/workspace",
        accessToken: "test-project-scoped-token",
      }),
    ).toMatchObject({ provider: "github", sourceControlProtocolVersion: 1 });
  });

  it("models environment Code Host connections by provider and Origin", () => {
    expect(
      parseConnectCodeHostRequest({
        provider: "github",
        origin: "https://github.com/",
        accessToken: "test-environment-token",
      }),
    ).toMatchObject({ provider: "github" });
    expect(
      parseCodeHostConnectionListResource({
        connections: [{ provider: "github", origin: "https://github.com" }],
      }),
    ).toHaveProperty("connections", expect.any(Array));
  });

  it("accepts a named Issue Session with an optional existing Workspace", () => {
    expect(
      parseStartSourceControlIssueJobRequest({
        executionMode: "elastic",
        sessionTitle: "  Repair private sorting Issue  ",
        sandboxProfileKey: "standard",
        workspaceId: "10000000-0000-4000-8000-000000000004",
      }),
    ).toEqual({
      executionMode: "elastic",
      sessionTitle: "Repair private sorting Issue",
      sandboxProfileKey: "standard",
      workspaceId: "10000000-0000-4000-8000-000000000004",
    });
  });
});
