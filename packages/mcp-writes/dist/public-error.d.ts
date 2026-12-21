import type { WriteSafetyError, WriteSafetyErrorCode, WriteSafetyErrorPayload } from "./errors.ts";
/** The safe public view of a typed error, shared by the MCP and HTTP adapters. */
export declare function publicWriteSafetyError(err: WriteSafetyError): WriteSafetyErrorPayload<WriteSafetyErrorCode>["error"];
