import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { JsonPath } from "@efpiva/observational-memory/source-json";

const COMMON = ["runId", "mirrorIdentity", "mirrorOrigin", "mirrorSourceFingerprint"] as const;
const USER = ["senderIsOwner", "senderId", "senderName", "upstreamUserText", "steerTargetRunId"] as const;
const USER_CONTAINERS = ["senderIdentity", "requesterOrigin", "modelPromptProjection", "transport"] as const;
const TRANSPORT = ["channel", "conversationRef", "messageId", "replyToId", "threadId"] as const;

/** Historical metadata is exact recorded evidence, never acceptance or authority.
 * Paths retain original RawValue bytes; validation does not normalize values. */
export function historicalMetadata(value: unknown, role: "user" | "assistant" | "toolResult", path: JsonPath,
  objectPaths: JsonPath[], valuePaths: JsonPath[]): void {
  try {
    const fields = role === "user" ? [...USER] : role === "assistant" ? ["turnTainted", "runTerminal", "resultContentSource"] : ["resultContentSource"];
    const containers = role === "user" ? [...USER_CONTAINERS] : role === "toolResult" ? ["toolOutput"] : [];
    const allowed = [...COMMON, ...fields, ...containers];
    const metadata = plainData(value, allowed, allowed);
    objectPaths.push(path);
    const identifier = (v: unknown) => text(v, 1024);
    const identityText = (v: unknown) => { const s = text(v, 2048); if (s.length > 512) throw new Error(); return s; };
    const present = (key: string) => Object.hasOwn(metadata, key);
    const leaves = (o: Record<string, unknown>, p: JsonPath, keys: readonly string[]) => {
      for (const key of keys) if (Object.hasOwn(o, key)) valuePaths.push([...p, key]);
    };
    // Retain the existing successful metadata field ordering before additions.
    leaves(metadata, path, role === "user" ? ["senderIsOwner", "senderId", "senderName"] : ["runId"]);
    if (present("senderIsOwner") && typeof metadata.senderIsOwner !== "boolean") throw new Error();
    for (const key of ["senderId", "senderName", ...COMMON, "resultContentSource"]) if (present(key)) identifier(metadata[key]);
    if (present("senderIdentity")) {
      const p = [...path, "senderIdentity"];
      const identityKeys = ["type", "id", "pluginId", "domain", "idKind", "accountId", "senderKind"];
      const identity = plainData(metadata.senderIdentity, identityKeys, identityKeys);
      const keys = identity.type === "profile" ? ["type", "id"] : identity.type === "remote" ? ["type", "pluginId", "domain", "idKind", "id"]
        : identity.type === "observation" ? ["type", "pluginId", "accountId", "senderKind", "id"] : undefined;
      if (!keys || Object.keys(identity).length !== keys.length || keys.some(k => !Object.hasOwn(identity, k))) throw new Error();
      plainData(identity, keys);
      for (const key of keys) {
        if (identity.type === "observation" && ["pluginId", "accountId"].includes(key) && identity[key] === null) continue;
        identityText(identity[key]);
      }
      if (identity.type === "observation" && !["human", "bot", "unknown"].includes(identity.senderKind as string)) throw new Error();
      objectPaths.push(p); leaves(identity, p, keys);
    }
    if (present("requesterOrigin")) {
      const p = [...path, "requesterOrigin"], origin = plainData(metadata.requesterOrigin, ["sessionKey", "operatorProfileId"], ["operatorProfileId"]);
      identifier(origin.sessionKey);
      if (Object.hasOwn(origin, "operatorProfileId")) identifier(origin.operatorProfileId);
      objectPaths.push(p); leaves(origin, p, ["sessionKey", "operatorProfileId"]);
    }
    if (present("modelPromptProjection")) {
      const p = [...path, "modelPromptProjection"], projection = plainData(metadata.modelPromptProjection, ["version", "text"]);
      if (projection.version !== 1) throw new Error();
      text(projection.text, 2 * 1024 * 1024, false);
      objectPaths.push(p); leaves(projection, p, ["version", "text"]);
    }
    leaves(metadata, path, role === "user" ? COMMON : COMMON.slice(1));
    if (present("upstreamUserText")) text(metadata.upstreamUserText, 2 * 1024 * 1024, false);
    if (present("steerTargetRunId")) identityText(metadata.steerTargetRunId);
    for (const key of ["turnTainted", "runTerminal"]) if (present(key) && typeof metadata[key] !== "boolean") throw new Error();
    leaves(metadata, path, role === "user" ? ["upstreamUserText", "steerTargetRunId"] : fields);
    if (present("transport")) {
      const p = [...path, "transport"], transport = plainData(metadata.transport, TRANSPORT, TRANSPORT);
      for (const key of Object.keys(transport)) identifier(transport[key]);
      objectPaths.push(p); leaves(transport, p, TRANSPORT);
      if (!Object.keys(transport).length) valuePaths.push(p);
    }
    if (present("toolOutput")) {
      const p = [...path, "toolOutput"], output = plainData(metadata.toolOutput, ["source", "modelInput", "outcome", "captureTruncated"], ["outcome", "captureTruncated"]);
      identifier(output.source); identifier(output.modelInput);
      if (Object.hasOwn(output, "outcome") && output.outcome !== "unknown") throw new Error();
      if (Object.hasOwn(output, "captureTruncated") && output.captureTruncated !== true) throw new Error();
      objectPaths.push(p); leaves(output, p, ["source", "modelInput", "outcome", "captureTruncated"]);
    }
    if (!Object.keys(metadata).length) valuePaths.push(path);
  } catch { throw "UNRESOLVED_SOURCE"; }
}
