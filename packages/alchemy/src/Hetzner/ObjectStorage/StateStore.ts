import { AwsClient } from "aws4fetch";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { XMLParser } from "fast-xml-parser";
import { decodeFqn, encodeFqn } from "../../FQN.ts";
import type { ReplacedResourceState, ResourceState } from "../../State/ResourceState.ts";
import { State, StateStoreError, type StateService } from "../../State/State.ts";
import { encodeState, reviveState } from "../../State/StateEncoding.ts";
import { recordStateStoreInit } from "../../Telemetry/Metrics.ts";

export interface HetznerObjectStorageStateStoreOptions {
  /**
   * Hetzner Object Storage Access Key ID.
   * @default process.env.HETZNER_S3_ACCESS_KEY_ID
   */
  accessKeyId?: string;
  /**
   * Hetzner Object Storage Secret Access Key.
   * @default process.env.HETZNER_S3_SECRET_ACCESS_KEY
   */
  secretAccessKey?: string;
  /**
   * The name of the bucket to store state in.
   */
  bucketName: string;
  /**
   * Hetzner Object Storage location (e.g. "fsn1", "hel1", "nbg1").
   * @default "fsn1"
   */
  location?: string;
  /**
   * Prefix applied to all object keys.
   * @default "alchemy"
   */
  prefix?: string;
}

const xmlParser = new XMLParser({
  ignoreAttributes: false,
  parseAttributeValue: false,
  trimValues: true,
});

export const makeHetznerObjectStorageState = (
  options: HetznerObjectStorageStateStoreOptions,
) =>
  Effect.gen(function* () {
    const location = options.location ?? "fsn1";
    const prefix = options.prefix ?? "alchemy";
    const bucketName = options.bucketName;
    const endpoint = `https://${location}.your-objectstorage.com`;

    const accessKeyId =
      options.accessKeyId ??
      (yield* Config.string("HETZNER_S3_ACCESS_KEY_ID").pipe(
        Config.withDefault(""),
      ));
    const secretAccessKey =
      options.secretAccessKey ??
      (yield* Config.string("HETZNER_S3_SECRET_ACCESS_KEY").pipe(
        Config.withDefault(""),
      ));

    const awsClient = new AwsClient({
      accessKeyId,
      secretAccessKey,
      service: "s3",
      region: location,
    });

    const s3Fetch = (
      method: string,
      objectPath: string,
      searchParams?: Record<string, string>,
      body?: string,
    ) =>
      Effect.tryPromise({
        try: () => {
          const url = new URL(
            `${endpoint}/${bucketName}${objectPath ? `/${objectPath}` : ""}`,
          );
          if (searchParams) {
            for (const [k, v] of Object.entries(searchParams)) {
              url.searchParams.set(k, v);
            }
          }
          const init: RequestInit = { method };
          if (body !== undefined) {
            init.body = body;
            init.headers = { "Content-Type": "application/json" };
          }
          return awsClient.fetch(url.toString(), init);
        },
        catch: (cause) =>
          new StateStoreError({
            message: `S3 ${method} ${objectPath} failed: ${cause instanceof Error ? cause.message : String(cause)}`,
            cause: cause instanceof Error ? cause : undefined,
          }),
      });

    const readText = (resp: Response) =>
      Effect.tryPromise({
        try: () => resp.text(),
        catch: (cause) =>
          new StateStoreError({
            message: `Failed to read response: ${cause instanceof Error ? cause.message : String(cause)}`,
            cause: cause instanceof Error ? cause : undefined,
          }),
      });

    interface ListResult {
      keys: string[];
      commonPrefixes: string[];
    }

    const listObjects = (
      listPrefix: string,
      delimiter?: string,
    ): Effect.Effect<ListResult, StateStoreError> =>
      Effect.gen(function* () {
        const keys: string[] = [];
        const commonPrefixes: string[] = [];
        let continuationToken: string | undefined;

        do {
          const params: Record<string, string> = {
            "list-type": "2",
            prefix: listPrefix,
          };
          if (delimiter) params.delimiter = delimiter;
          if (continuationToken)
            params["continuation-token"] = continuationToken;

          const resp = yield* s3Fetch("GET", "", params);
          if (!resp.ok) {
            const text = yield* readText(resp).pipe(
              Effect.catchAll(() => Effect.succeed("")),
            );
            return yield* Effect.fail(
              new StateStoreError({
                message: `List objects (prefix=${listPrefix}) failed (${resp.status}): ${text}`,
              }),
            );
          }

          const text = yield* readText(resp);
          const parsed = xmlParser.parse(text) as Record<string, unknown>;
          const root = (
            parsed.ListBucketResult ?? {}
          ) as Record<string, unknown>;

          const contents = root.Contents
            ? Array.isArray(root.Contents)
              ? root.Contents
              : [root.Contents]
            : [];
          for (const obj of contents as Array<{ Key?: string }>) {
            if (obj.Key) keys.push(obj.Key);
          }

          const prefixes = root.CommonPrefixes
            ? Array.isArray(root.CommonPrefixes)
              ? root.CommonPrefixes
              : [root.CommonPrefixes]
            : [];
          for (const p of prefixes as Array<{ Prefix?: string }>) {
            if (p.Prefix) commonPrefixes.push(p.Prefix);
          }

          const nextToken = root.NextContinuationToken;
          continuationToken =
            typeof nextToken === "string" ? nextToken : undefined;
        } while (continuationToken);

        return { keys, commonPrefixes };
      });

    const objectKey = (stack: string, stage: string, fqn: string) =>
      `${prefix}/${stack}/${stage}/${encodeFqn(fqn)}.json`;

    const stagePfx = (stack: string, stage: string) =>
      `${prefix}/${stack}/${stage}/`;

    const stackPfx = (stack: string) => `${prefix}/${stack}/`;

    const rootPfx = `${prefix}/`;

    const state: StateService = {
      id: "hetzner-object-storage",

      listStacks: () =>
        Effect.gen(function* () {
          const { commonPrefixes } = yield* listObjects(rootPfx, "/");
          return commonPrefixes.map((p) =>
            p.slice(rootPfx.length).replace(/\/$/, ""),
          );
        }),

      listStages: (stack) =>
        Effect.gen(function* () {
          const pfx = stackPfx(stack);
          const { commonPrefixes } = yield* listObjects(pfx, "/");
          return commonPrefixes.map((p) =>
            p.slice(pfx.length).replace(/\/$/, ""),
          );
        }),

      get: ({ stack, stage, fqn }) =>
        Effect.gen(function* () {
          const key = objectKey(stack, stage, fqn);
          const resp = yield* s3Fetch("GET", key);
          if (resp.status === 404) return undefined;
          if (!resp.ok) {
            return yield* Effect.fail(
              new StateStoreError({
                message: `GET ${key} failed (${resp.status})`,
              }),
            );
          }
          const text = yield* readText(resp);
          return JSON.parse(text, reviveState) as ResourceState;
        }),

      getReplacedResources: ({ stack, stage }) =>
        Effect.gen(function* () {
          const fqns = yield* state.list({ stack, stage });
          const states = yield* Effect.all(
            fqns.map((fqn) => state.get({ stack, stage, fqn })),
            { concurrency: "unbounded" },
          );
          return states.filter(
            (r): r is ReplacedResourceState => r?.status === "replaced",
          );
        }),

      set: (request) =>
        Effect.gen(function* () {
          const { stack, stage, fqn } = request;
          const key = objectKey(stack, stage, fqn);
          const body = JSON.stringify(encodeState(request.value), null, 2);
          const resp = yield* s3Fetch("PUT", key, undefined, body);
          if (!resp.ok) {
            return yield* Effect.fail(
              new StateStoreError({
                message: `PUT ${key} failed (${resp.status})`,
              }),
            );
          }
          return request.value;
        }),

      delete: ({ stack, stage, fqn }) =>
        Effect.gen(function* () {
          const key = objectKey(stack, stage, fqn);
          const resp = yield* s3Fetch("DELETE", key);
          if (!resp.ok && resp.status !== 404) {
            return yield* Effect.fail(
              new StateStoreError({
                message: `DELETE ${key} failed (${resp.status})`,
              }),
            );
          }
        }),

      deleteStack: ({ stack, stage }) =>
        Effect.gen(function* () {
          const pfx = stage ? stagePfx(stack, stage) : stackPfx(stack);
          const { keys } = yield* listObjects(pfx);
          yield* Effect.all(
            keys.map((key) =>
              Effect.gen(function* () {
                const resp = yield* s3Fetch("DELETE", key);
                if (!resp.ok && resp.status !== 404) {
                  return yield* Effect.fail(
                    new StateStoreError({
                      message: `DELETE ${key} failed (${resp.status})`,
                    }),
                  );
                }
              }),
            ),
            { concurrency: "unbounded", discard: true },
          );
        }),

      list: ({ stack, stage }) =>
        Effect.gen(function* () {
          const pfx = stagePfx(stack, stage);
          const { keys } = yield* listObjects(pfx);
          return keys
            .filter((k) => k.endsWith(".json"))
            .map((k) =>
              decodeFqn(k.slice(pfx.length).replace(/\.json$/, "")),
            );
        }),
    };

    return state;
  });

/**
 * Layer that provides the Hetzner Object Storage state store.
 *
 * Stores Alchemy state as JSON objects in a Hetzner Object Storage bucket
 * using the S3-compatible API with AWS Signature V4 signing via `aws4fetch`.
 *
 * @example
 * ## Basic usage
 *
 * ```typescript
 * import { hetznerObjectStorageState } from "alchemy/Hetzner";
 *
 * const app = await alchemy("my-app", {
 *   state: hetznerObjectStorageState({
 *     bucketName: "my-alchemy-state",
 *     location: "fsn1",
 *     accessKeyId: process.env.HETZNER_S3_ACCESS_KEY_ID,
 *     secretAccessKey: process.env.HETZNER_S3_SECRET_ACCESS_KEY,
 *   }),
 * });
 * ```
 *
 * @section Configuration
 * @example Environment variables
 * ```typescript
 * // Set HETZNER_S3_ACCESS_KEY_ID and HETZNER_S3_SECRET_ACCESS_KEY
 * // in your environment to omit them from the options.
 * const app = await alchemy("my-app", {
 *   state: hetznerObjectStorageState({ bucketName: "my-alchemy-state" }),
 * });
 * ```
 */
export const hetznerObjectStorageState = (
  options: HetznerObjectStorageStateStoreOptions,
) =>
  Layer.effect(
    State,
    makeHetznerObjectStorageState(options).pipe(recordStateStoreInit),
  );
