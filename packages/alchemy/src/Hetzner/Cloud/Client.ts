import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as HttpClient from "effect/unstable/http/HttpClient";
import * as HttpClientRequest from "effect/unstable/http/HttpClientRequest";
import type { HttpMethod } from "effect/unstable/http/HttpMethod";
import { Credentials } from "./Credentials.ts";

export class HetznerApiError extends Data.TaggedError("HetznerApiError")<{
  status: number;
  method: string;
  url: string;
  message: string;
  code?: string;
  body?: unknown;
}> {}

const retrySchedule = Schedule.both(
  Schedule.exponential(Duration.millis(500), 1.5),
  Schedule.recurs(6),
);

const shouldRetry = (e: HetznerApiError) =>
  e.status === 429 || e.status >= 500;

const request = <A>(
  method: HttpMethod,
  path: string,
  body?: unknown,
): Effect.Effect<A, HetznerApiError, Credentials | HttpClient.HttpClient> =>
  Effect.gen(function* () {
    const creds = yield* Credentials;
    const client = yield* HttpClient.HttpClient;
    const url = `${creds.baseUrl}${path}`;

    let req = HttpClientRequest.make(method)(url).pipe(
      HttpClientRequest.setHeader(
        "Authorization",
        `Bearer ${Redacted.value(creds.token)}`,
      ),
      HttpClientRequest.setHeader("Accept", "application/json"),
    );
    if (body !== undefined) {
      req = yield* HttpClientRequest.bodyJson(body)(req).pipe(
        Effect.mapError(
          (e) =>
            new HetznerApiError({
              status: 0,
              method,
              url,
              message: `Failed to serialize body: ${String(e)}`,
            }),
        ),
      );
    }

    const response = yield* client.execute(req).pipe(
      Effect.scoped,
      Effect.mapError(
        (e) =>
          new HetznerApiError({
            status: 0,
            method,
            url,
            message: `Network error: ${String(e)}`,
          }),
      ),
    );

    if (response.status === 204) {
      return undefined as A;
    }

    const text = yield* response.text.pipe(
      Effect.mapError(
        (e) =>
          new HetznerApiError({
            status: response.status,
            method,
            url,
            message: `Failed to read response body: ${String(e)}`,
          }),
      ),
    );

    let parsed: unknown;
    try {
      parsed = text.length > 0 ? JSON.parse(text) : undefined;
    } catch {
      parsed = text;
    }

    if (response.status >= 400) {
      const err =
        typeof parsed === "object" && parsed != null
          ? (parsed as { error?: { message?: string; code?: string } }).error
          : undefined;
      return yield* new HetznerApiError({
        status: response.status,
        method,
        url,
        message: err?.message ?? `HTTP ${response.status}`,
        code: err?.code,
        body: parsed,
      });
    }

    return parsed as A;
  }).pipe(
    Effect.retry({
      while: (e: HetznerApiError) => shouldRetry(e),
      schedule: retrySchedule,
    }),
  );

export const get = <A>(
  path: string,
): Effect.Effect<A, HetznerApiError, Credentials | HttpClient.HttpClient> =>
  request<A>("GET", path);

export const post = <A>(
  path: string,
  body?: unknown,
): Effect.Effect<A, HetznerApiError, Credentials | HttpClient.HttpClient> =>
  request<A>("POST", path, body);

export const put = <A>(
  path: string,
  body?: unknown,
): Effect.Effect<A, HetznerApiError, Credentials | HttpClient.HttpClient> =>
  request<A>("PUT", path, body);

export const del = (
  path: string,
): Effect.Effect<void, HetznerApiError, Credentials | HttpClient.HttpClient> =>
  request<void>("DELETE", path);

export interface HetznerAction {
  id: number;
  status: "running" | "success" | "error";
  error?: { code: string; message: string };
}

export class ActionFailed extends Data.TaggedError("ActionFailed")<{
  actionId: number;
  message: string;
}> {}

class ActionPending extends Data.TaggedError("ActionPending")<{
  actionId: number;
}> {}

export const waitForAction = (
  actionId: number,
): Effect.Effect<
  void,
  ActionFailed | HetznerApiError,
  Credentials | HttpClient.HttpClient
> =>
  get<{ action: HetznerAction }>(`/actions/${actionId}`).pipe(
    Effect.flatMap(
      ({
        action,
      }): Effect.Effect<void, ActionFailed | ActionPending> => {
        if (action.status === "success") return Effect.void;
        if (action.status === "error") {
          return Effect.fail(
            new ActionFailed({
              actionId,
              message: action.error?.message ?? "Unknown error",
            }),
          );
        }
        return Effect.fail(new ActionPending({ actionId }));
      },
    ),
    Effect.retry({
      while: (e: unknown) =>
        (e as { _tag?: string })._tag === "ActionPending" ||
        (e as { _tag?: string })._tag === "HetznerApiError",
      schedule: Schedule.both(
        Schedule.exponential(Duration.millis(1000), 1.5),
        Schedule.recurs(120),
      ),
    }),
    Effect.catchTag("ActionPending", () => Effect.void),
  );

export const deleteAndWait = (
  path: string,
): Effect.Effect<
  void,
  ActionFailed | HetznerApiError,
  Credentials | HttpClient.HttpClient
> =>
  Effect.gen(function* () {
    const result = yield* request<{ action?: HetznerAction } | undefined>(
      "DELETE",
      path,
    ).pipe(
      Effect.catchTag("HetznerApiError", (e) =>
        e.status === 404 ? Effect.succeed(undefined) : Effect.fail(e),
      ),
    );
    if (result?.action?.id) {
      yield* waitForAction(result.action.id);
    }
  });
