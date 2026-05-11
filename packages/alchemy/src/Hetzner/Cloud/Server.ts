import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/unstable/http/HttpClient";
import * as Schedule from "effect/Schedule";
import { isResolved } from "../../Diff.ts";
import { createPhysicalName } from "../../PhysicalName.ts";
import * as Provider from "../../Provider.ts";
import { Resource } from "../../Resource.ts";
import * as client from "./Client.ts";
import { Credentials } from "./Credentials.ts";
import type { Firewall } from "./Firewall.ts";
import type { Network } from "./Network.ts";
import type { Providers } from "./Providers.ts";
import type { SshKey } from "./SshKey.ts";

export type ServerPublicNet = {
  ipv4?: { ip: string; dnsPtr: string; id: number } | null;
  ipv6?: { ip: string; dnsPtr: string[]; id: number } | null;
};

export type ServerPrivateNet = {
  networkId: number;
  ip: string;
  aliasIps: string[];
  macAddress: string;
};

export type ServerStatus =
  | "initializing"
  | "starting"
  | "running"
  | "stopping"
  | "off"
  | "deleting"
  | "rebuilding"
  | "migrating"
  | "unknown";

export type ServerProps = {
  name?: string;
  /** e.g. "cx22", "cpx11" — immutable after creation */
  serverType: string;
  /** e.g. "ubuntu-24.04" — immutable after creation */
  image: string;
  /** e.g. "fsn1", "nbg1", "hel1" — mutually exclusive with datacenter */
  location?: string;
  /** mutually exclusive with location */
  datacenter?: string;
  /** SSH key names or IDs to inject at creation — immutable after creation */
  sshKeys?: Array<string | SshKey>;
  /** Network IDs or Network resources to attach — immutable after creation */
  networks?: Array<string | number | Network>;
  /** Firewall IDs or Firewall resources to apply — immutable after creation */
  firewalls?: Array<string | number | Firewall>;
  /** Cloud-init user-data script — immutable after creation */
  userData?: string;
  labels?: Record<string, string>;
  publicNet?: { enableIpv4?: boolean; enableIpv6?: boolean };
};

export type Server = Resource<
  "Hetzner.Cloud.Server",
  ServerProps,
  {
    id: number;
    name: string;
    status: ServerStatus;
    publicNet: ServerPublicNet;
    privateNet: ServerPrivateNet[];
    datacenter: string;
    location: string;
    labels: Record<string, string>;
    created: string;
  },
  never,
  Providers
>;

export const Server = Resource<Server>("Hetzner.Cloud.Server");

interface HetznerServerData {
  id: number;
  name: string;
  status: string;
  public_net: {
    ipv4?: { ip: string; dns_ptr: string; id: number } | null;
    ipv6?: {
      ip: string;
      dns_ptr_entries: { ip: string; dns_ptr: string }[];
      id: number;
    } | null;
  };
  private_net: Array<{
    network: number;
    ip: string;
    alias_ips: string[];
    mac_address: string;
  }>;
  datacenter: { location: { name: string }; name: string };
  created: string;
  labels: Record<string, string>;
}

const mapServer = (raw: HetznerServerData) => ({
  id: raw.id,
  name: raw.name,
  status: raw.status as ServerStatus,
  publicNet: {
    ipv4: raw.public_net.ipv4
      ? {
          ip: raw.public_net.ipv4.ip,
          dnsPtr: raw.public_net.ipv4.dns_ptr,
          id: raw.public_net.ipv4.id,
        }
      : null,
    ipv6: raw.public_net.ipv6
      ? {
          ip: raw.public_net.ipv6.ip,
          dnsPtr: (raw.public_net.ipv6.dns_ptr_entries ?? []).map(
            (e) => e.dns_ptr,
          ),
          id: raw.public_net.ipv6.id,
        }
      : null,
  },
  privateNet: (raw.private_net ?? []).map((pn) => ({
    networkId: pn.network,
    ip: pn.ip,
    aliasIps: pn.alias_ips,
    macAddress: pn.mac_address,
  })),
  datacenter: raw.datacenter.name,
  location: raw.datacenter.location.name,
  labels: raw.labels ?? {},
  created: raw.created,
});

const resolveStringIds = (
  items: Array<string | number | { id: number } | { name: string }> | undefined,
): string[] => {
  if (!items) return [];
  return items.map((item) => {
    if (typeof item === "string") return item;
    if (typeof item === "number") return String(item);
    if ("id" in item) return String(item.id);
    return (item as { name: string }).name;
  });
};

class ServerNotRunning extends Data.TaggedError("ServerNotRunning")<{
  serverId: number;
  status: string;
}> {}

const pollUntilRunning = (
  serverId: number,
): Effect.Effect<
  void,
  client.HetznerApiError,
  Credentials | HttpClient.HttpClient
> =>
  client
    .get<{ server: HetznerServerData }>(`/servers/${serverId}`)
    .pipe(
      Effect.flatMap(({ server }) =>
        server.status === "running"
          ? Effect.void
          : Effect.fail(
              new ServerNotRunning({ serverId, status: server.status }),
            ),
      ),
      Effect.retry({
        while: (e: unknown) =>
          (e as { _tag?: string })._tag === "ServerNotRunning",
        schedule: Schedule.both(
          Schedule.exponential(Duration.millis(1000), 1.5),
          Schedule.recurs(60),
        ),
      }),
      Effect.catchTag("ServerNotRunning", (e) =>
        Effect.die(
          `Server ${e.serverId} did not reach running status (last: ${e.status})`,
        ),
      ),
    );

export const ServerProvider = () =>
  Provider.effect(
    Server,
    Effect.gen(function* () {
      const createName = (id: string, name: string | undefined) =>
        name
          ? Effect.succeed(name)
          : createPhysicalName({ id, maxLength: 63 });

      return {
        stables: ["id"],
        diff: Effect.fn(function* ({ id, olds, news, output }) {
          if (!isResolved(news)) return undefined;
          // Immutable fields trigger replacement
          if (
            output !== undefined &&
            (news.serverType !== olds?.serverType ||
              news.image !== olds?.image ||
              news.userData !== olds?.userData ||
              JSON.stringify(resolveStringIds(news.sshKeys).sort()) !==
                JSON.stringify(resolveStringIds(olds?.sshKeys).sort()) ||
              JSON.stringify(resolveStringIds(news.networks).sort()) !==
                JSON.stringify(resolveStringIds(olds?.networks).sort()) ||
              JSON.stringify(resolveStringIds(news.firewalls).sort()) !==
                JSON.stringify(resolveStringIds(olds?.firewalls).sort()))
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
            return yield* client
              .get<{ server: HetznerServerData }>(`/servers/${output.id}`)
              .pipe(
                Effect.map((r) => mapServer(r.server)),
                Effect.catchTag("HetznerApiError", (e) =>
                  e.status === 404
                    ? Effect.succeed(undefined)
                    : Effect.fail(e),
                ),
              );
          }
          const name = yield* createName(id, olds?.name);
          const result = yield* client.get<{ servers: HetznerServerData[] }>(
            `/servers?name=${encodeURIComponent(name)}`,
          );
          const found = result.servers[0];
          return found ? mapServer(found) : undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output }) {
          if (output) {
            const result = yield* client.put<{ server: HetznerServerData }>(
              `/servers/${output.id}`,
              { name: output.name, labels: news.labels ?? {} },
            );
            return mapServer(result.server);
          }

          const name = yield* createName(id, news.name);
          const body: Record<string, unknown> = {
            name,
            server_type: news.serverType,
            image: news.image,
            labels: news.labels ?? {},
          };
          if (news.location) body.location = news.location;
          if (news.datacenter) body.datacenter = news.datacenter;

          const sshKeys = resolveStringIds(news.sshKeys);
          if (sshKeys.length) body.ssh_keys = sshKeys;

          const networks = resolveStringIds(news.networks).map(Number);
          if (networks.length) body.networks = networks;

          const firewalls = resolveStringIds(news.firewalls);
          if (firewalls.length) {
            body.firewalls = firewalls.map((fw) => ({ firewall: fw }));
          }

          if (news.userData) body.user_data = news.userData;
          if (news.publicNet) {
            body.public_net = {
              enable_ipv4: news.publicNet.enableIpv4 ?? true,
              enable_ipv6: news.publicNet.enableIpv6 ?? true,
            };
          }

          // Retry on 409 name-conflict: Hetzner may hold the name briefly
          // after a force-replace delete before freeing it.
          const deadline = Date.now() + 60_000;
          let raw: HetznerServerData | undefined;
          while (true) {
            const result = yield* client
              .post<{ server: HetznerServerData }>("/servers", body)
              .pipe(
                Effect.map((r) => ({ ok: true as const, server: r.server })),
                Effect.catchTag("HetznerApiError", (e) =>
                  e.status === 409 && Date.now() < deadline
                    ? Effect.succeed({ ok: false as const })
                    : Effect.fail(e),
                ),
              );
            if (result.ok) {
              raw = result.server;
              break;
            }
            yield* Effect.sleep(Duration.seconds(2));
          }

          yield* pollUntilRunning(raw!.id);

          const { server: ready } = yield* client.get<{
            server: HetznerServerData;
          }>(`/servers/${raw!.id}`);
          return mapServer(ready);
        }),
        delete: Effect.fn(function* ({ output }) {
          yield* client.deleteAndWait(`/servers/${output.id}`).pipe(
            Effect.catchTag("HetznerApiError", (e) =>
              e.status === 404 ? Effect.void : Effect.fail(e),
            ),
          );
        }),
      };
    }),
  ) satisfies Effect.Effect<unknown, never, Credentials | HttpClient.HttpClient>;
