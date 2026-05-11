import * as Effect from "effect/Effect";
import * as HttpClient from "effect/unstable/http/HttpClient";
import { isResolved } from "../../Diff.ts";
import { createPhysicalName } from "../../PhysicalName.ts";
import * as Provider from "../../Provider.ts";
import { Resource } from "../../Resource.ts";
import * as client from "./Client.ts";
import { Credentials } from "./Credentials.ts";
import type { Providers } from "./Providers.ts";

const VALID_KEY_PREFIXES = [
  "ssh-rsa",
  "ssh-ed25519",
  "ecdsa-sha2-nistp256",
  "ecdsa-sha2-nistp384",
  "ecdsa-sha2-nistp521",
  "sk-ssh-ed25519@openssh.com",
];

export type SshKeyProps = {
  name?: string;
  publicKey: string;
  labels?: Record<string, string>;
};

export type SshKey = Resource<
  "Hetzner.Cloud.SshKey",
  SshKeyProps,
  {
    id: number;
    name: string;
    fingerprint: string;
    publicKey: string;
    labels: Record<string, string>;
    created: string;
  },
  never,
  Providers
>;

export const SshKey = Resource<SshKey>("Hetzner.Cloud.SshKey");

interface HetznerSshKeyData {
  id: number;
  name: string;
  fingerprint: string;
  public_key: string;
  labels: Record<string, string>;
  created: string;
}

const mapSshKey = (raw: HetznerSshKeyData) => ({
  id: raw.id,
  name: raw.name,
  fingerprint: raw.fingerprint,
  publicKey: raw.public_key,
  labels: raw.labels ?? {},
  created: raw.created,
});

export const SshKeyProvider = () =>
  Provider.effect(
    SshKey,
    Effect.gen(function* () {
      const createName = (id: string, name: string | undefined) =>
        name
          ? Effect.succeed(name)
          : createPhysicalName({ id, maxLength: 64 });

      return {
        stables: ["id"],
        diff: Effect.fn(function* ({ id, olds, news, output }) {
          if (!isResolved(news)) return undefined;
          if (
            news.publicKey !== undefined &&
            output?.publicKey !== undefined &&
            news.publicKey !== output.publicKey
          ) {
            return { action: "replace" } as const;
          }
          const newName = yield* createName(id, news.name);
          const oldName = output?.name ?? (yield* createName(id, olds?.name));
          if (
            newName !== oldName ||
            JSON.stringify(news.labels ?? {}) !==
              JSON.stringify(output?.labels ?? {})
          ) {
            return { action: "update" } as const;
          }
          return undefined;
        }),
        read: Effect.fn(function* ({ id, output, olds }) {
          if (output?.id) {
            const result = yield* client
              .get<{ ssh_key: HetznerSshKeyData }>(`/ssh_keys/${output.id}`)
              .pipe(
                Effect.map((r) => ({ ...output, ...mapSshKey(r.ssh_key) })),
                Effect.catchTag("HetznerApiError", (e) =>
                  e.status === 404
                    ? Effect.succeed(undefined)
                    : Effect.fail(e),
                ),
              );
            return result;
          }
          const name = yield* createName(id, olds?.name);
          const result = yield* client.get<{
            ssh_keys: HetznerSshKeyData[];
          }>(`/ssh_keys?name=${encodeURIComponent(name)}`);
          const found = result.ssh_keys[0];
          if (!found) return undefined;
          return mapSshKey(found);
        }),
        reconcile: Effect.fn(function* ({ id, news, output }) {
          if (!VALID_KEY_PREFIXES.some((p) => news.publicKey.startsWith(p))) {
            return yield* Effect.die(
              `Invalid SSH public key format. Key must start with one of: ${VALID_KEY_PREFIXES.join(", ")}`,
            );
          }

          if (output) {
            const result = yield* client.put<{ ssh_key: HetznerSshKeyData }>(
              `/ssh_keys/${output.id}`,
              { name: output.name, labels: news.labels ?? {} },
            );
            return { ...output, ...mapSshKey(result.ssh_key) };
          }

          const name = yield* createName(id, news.name);
          const result = yield* client.post<{ ssh_key: HetznerSshKeyData }>(
            "/ssh_keys",
            {
              name,
              public_key: news.publicKey,
              labels: news.labels ?? {},
            },
          );
          return mapSshKey(result.ssh_key);
        }),
        delete: Effect.fn(function* ({ output }) {
          yield* client.del(`/ssh_keys/${output.id}`).pipe(
            Effect.catchTag("HetznerApiError", (e) =>
              e.status === 404 ? Effect.void : Effect.fail(e),
            ),
          );
        }),
      };
    }),
  ) satisfies Effect.Effect<unknown, never, Credentials | HttpClient.HttpClient>;
