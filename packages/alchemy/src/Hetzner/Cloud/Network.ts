import * as Effect from "effect/Effect";
import * as HttpClient from "effect/unstable/http/HttpClient";
import { isResolved } from "../../Diff.ts";
import { createPhysicalName } from "../../PhysicalName.ts";
import * as Provider from "../../Provider.ts";
import { Resource } from "../../Resource.ts";
import * as client from "./Client.ts";
import { Credentials } from "./Credentials.ts";
import type { Providers } from "./Providers.ts";

export type SubnetConfig = {
  type: "cloud" | "server" | "vswitch";
  networkZone: string;
  ipRange?: string;
  vswitchId?: number;
};

export type NetworkProps = {
  name?: string;
  /** CIDR notation, e.g. "10.0.0.0/16". Immutable after creation. */
  ipRange: string;
  subnets?: SubnetConfig[];
  labels?: Record<string, string>;
};

export type Network = Resource<
  "Hetzner.Cloud.Network",
  NetworkProps,
  {
    id: number;
    name: string;
    ipRange: string;
    subnets: SubnetConfig[];
    labels: Record<string, string>;
    servers: number[];
    created: string;
  },
  never,
  Providers
>;

export const Network = Resource<Network>("Hetzner.Cloud.Network");

interface HetznerNetworkData {
  id: number;
  name: string;
  ip_range: string;
  subnets: Array<{
    type: string;
    network_zone: string;
    ip_range?: string;
    vswitch_id?: number;
  }>;
  labels: Record<string, string>;
  servers: number[];
  created: string;
}

const mapNetwork = (raw: HetznerNetworkData) => ({
  id: raw.id,
  name: raw.name,
  ipRange: raw.ip_range,
  subnets: (raw.subnets ?? []).map((s) => ({
    type: s.type as SubnetConfig["type"],
    networkZone: s.network_zone,
    ipRange: s.ip_range,
    vswitchId: s.vswitch_id,
  })),
  labels: raw.labels ?? {},
  servers: raw.servers ?? [],
  created: raw.created,
});

const toApiSubnet = (s: SubnetConfig): Record<string, unknown> => {
  const obj: Record<string, unknown> = {
    type: s.type,
    network_zone: s.networkZone,
  };
  if (s.ipRange !== undefined) obj.ip_range = s.ipRange;
  if (s.vswitchId !== undefined) obj.vswitch_id = s.vswitchId;
  return obj;
};

const subnetKey = (s: SubnetConfig) =>
  [s.type, s.networkZone, s.ipRange ?? "", s.vswitchId ?? ""].join("|");

export const NetworkProvider = () =>
  Provider.effect(
    Network,
    Effect.gen(function* () {
      const createName = (id: string, name: string | undefined) =>
        name ? Effect.succeed(name) : createPhysicalName({ id });

      return {
        stables: ["id"],
        diff: Effect.fn(function* ({ id, olds, news, output }) {
          if (!isResolved(news)) return undefined;
          if (
            output?.ipRange !== undefined &&
            news.ipRange !== output.ipRange
          ) {
            return { action: "replace" } as const;
          }
          const newName = yield* createName(id, news.name);
          const oldName = output?.name ?? (yield* createName(id, olds?.name));
          if (
            newName !== oldName ||
            JSON.stringify(news.labels ?? {}) !==
              JSON.stringify(output?.labels ?? {}) ||
            JSON.stringify((news.subnets ?? []).map(subnetKey).sort()) !==
              JSON.stringify((output?.subnets ?? []).map(subnetKey).sort())
          ) {
            return { action: "update" } as const;
          }
          return undefined;
        }),
        read: Effect.fn(function* ({ id, output, olds }) {
          if (output?.id) {
            return yield* client
              .get<{ network: HetznerNetworkData }>(`/networks/${output.id}`)
              .pipe(
                Effect.map((r) => mapNetwork(r.network)),
                Effect.catchTag("HetznerApiError", (e) =>
                  e.status === 404
                    ? Effect.succeed(undefined)
                    : Effect.fail(e),
                ),
              );
          }
          const name = yield* createName(id, olds?.name);
          const result = yield* client.get<{ networks: HetznerNetworkData[] }>(
            `/networks?name=${encodeURIComponent(name)}`,
          );
          const found = result.networks[0];
          return found ? mapNetwork(found) : undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output }) {
          if (output) {
            const networkId = output.id;
            yield* client.put(`/networks/${networkId}`, {
              name: output.name,
              labels: news.labels ?? {},
            });

            const currentKeys = new Set(
              (output.subnets ?? []).map(subnetKey),
            );
            const desiredSubnets = news.subnets ?? [];
            const desiredKeys = new Set(desiredSubnets.map(subnetKey));

            const toAdd = desiredSubnets.filter(
              (s) => !currentKeys.has(subnetKey(s)),
            );
            const toRemove = (output.subnets ?? []).filter(
              (s) => !desiredKeys.has(subnetKey(s)),
            );

            yield* Effect.all(
              [
                ...toAdd.map((s) =>
                  client.post(
                    `/networks/${networkId}/actions/add_subnet`,
                    toApiSubnet(s),
                  ),
                ),
                ...toRemove.map((s) =>
                  client.post(
                    `/networks/${networkId}/actions/delete_subnet`,
                    toApiSubnet(s),
                  ),
                ),
              ],
              { concurrency: "unbounded" },
            );

            const updated = yield* client.get<{ network: HetznerNetworkData }>(
              `/networks/${networkId}`,
            );
            return mapNetwork(updated.network);
          }

          const name = yield* createName(id, news.name);
          const body: Record<string, unknown> = {
            name,
            ip_range: news.ipRange,
            labels: news.labels ?? {},
          };
          if (news.subnets?.length) {
            body.subnets = news.subnets.map(toApiSubnet);
          }
          const result = yield* client.post<{ network: HetznerNetworkData }>(
            "/networks",
            body,
          );
          return mapNetwork(result.network);
        }),
        delete: Effect.fn(function* ({ output }) {
          yield* client.del(`/networks/${output.id}`).pipe(
            Effect.catchTag("HetznerApiError", (e) =>
              e.status === 404 ? Effect.void : Effect.fail(e),
            ),
          );
        }),
      };
    }),
  ) satisfies Effect.Effect<unknown, never, Credentials | HttpClient.HttpClient>;
