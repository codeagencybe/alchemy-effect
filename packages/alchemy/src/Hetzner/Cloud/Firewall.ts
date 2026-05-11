import * as Effect from "effect/Effect";
import * as HttpClient from "effect/unstable/http/HttpClient";
import { isResolved } from "../../Diff.ts";
import { createPhysicalName } from "../../PhysicalName.ts";
import * as Provider from "../../Provider.ts";
import { Resource } from "../../Resource.ts";
import * as client from "./Client.ts";
import { Credentials } from "./Credentials.ts";
import type { Providers } from "./Providers.ts";

export type FirewallRule = {
  direction: "in" | "out";
  protocol: "tcp" | "udp" | "icmp" | "esp" | "gre";
  port?: string;
  sourceIps?: string[];
  destinationIps?: string[];
  description?: string;
};

export type FirewallProps = {
  name?: string;
  rules: FirewallRule[];
  labels?: Record<string, string>;
};

export type Firewall = Resource<
  "Hetzner.Cloud.Firewall",
  FirewallProps,
  {
    id: number;
    name: string;
    rules: FirewallRule[];
    labels: Record<string, string>;
    created: string;
  },
  never,
  Providers
>;

export const Firewall = Resource<Firewall>("Hetzner.Cloud.Firewall");

interface HetznerFirewallRule {
  direction: "in" | "out";
  protocol: string;
  port?: string;
  source_ips?: string[];
  destination_ips?: string[];
  description?: string;
}

interface HetznerFirewallData {
  id: number;
  name: string;
  created: string;
  labels: Record<string, string>;
  rules: HetznerFirewallRule[];
}

const toApiRule = (rule: FirewallRule): HetznerFirewallRule => {
  const r: HetznerFirewallRule = {
    direction: rule.direction,
    protocol: rule.protocol,
  };
  if (rule.port !== undefined) r.port = rule.port;
  if (rule.sourceIps !== undefined) r.source_ips = rule.sourceIps;
  if (rule.destinationIps !== undefined)
    r.destination_ips = rule.destinationIps;
  if (rule.description !== undefined) r.description = rule.description;
  return r;
};

const fromApiRule = (r: HetznerFirewallRule): FirewallRule => {
  const rule: FirewallRule = {
    direction: r.direction,
    protocol: r.protocol as FirewallRule["protocol"],
  };
  if (r.port !== undefined) rule.port = r.port;
  if (r.source_ips !== undefined) rule.sourceIps = r.source_ips;
  if (r.destination_ips !== undefined) rule.destinationIps = r.destination_ips;
  if (r.description !== undefined) rule.description = r.description;
  return rule;
};

const mapFirewall = (raw: HetznerFirewallData) => ({
  id: raw.id,
  name: raw.name,
  rules: (raw.rules ?? []).map(fromApiRule),
  labels: raw.labels ?? {},
  created: raw.created,
});

export const FirewallProvider = () =>
  Provider.effect(
    Firewall,
    Effect.gen(function* () {
      const createName = (id: string, name: string | undefined) =>
        name ? Effect.succeed(name) : createPhysicalName({ id });

      return {
        stables: ["id"],
        diff: Effect.fn(function* ({ id, olds, news, output }) {
          if (!isResolved(news)) return undefined;
          const newName = yield* createName(id, news.name);
          const oldName = output?.name ?? (yield* createName(id, olds?.name));
          if (
            newName !== oldName ||
            JSON.stringify(news.labels ?? {}) !==
              JSON.stringify(output?.labels ?? {}) ||
            JSON.stringify(news.rules.map(toApiRule)) !==
              JSON.stringify((output?.rules ?? []).map(toApiRule))
          ) {
            return { action: "update" } as const;
          }
          return undefined;
        }),
        read: Effect.fn(function* ({ id, output, olds }) {
          if (output?.id) {
            return yield* client
              .get<{ firewall: HetznerFirewallData }>(
                `/firewalls/${output.id}`,
              )
              .pipe(
                Effect.map((r) => mapFirewall(r.firewall)),
                Effect.catchTag("HetznerApiError", (e) =>
                  e.status === 404
                    ? Effect.succeed(undefined)
                    : Effect.fail(e),
                ),
              );
          }
          const name = yield* createName(id, olds?.name);
          const result = yield* client.get<{
            firewalls: HetznerFirewallData[];
          }>(`/firewalls?name=${encodeURIComponent(name)}`);
          const found = result.firewalls[0];
          return found ? mapFirewall(found) : undefined;
        }),
        reconcile: Effect.fn(function* ({ id, news, output }) {
          const rules = news.rules.map(toApiRule);

          if (output) {
            const firewallId = output.id;
            yield* client.put(`/firewalls/${firewallId}`, {
              name: output.name,
              labels: news.labels ?? {},
            });
            yield* client.post(
              `/firewalls/${firewallId}/actions/set_rules`,
              { rules },
            );
            return {
              ...output,
              rules: news.rules,
              labels: news.labels ?? {},
            };
          }

          const name = yield* createName(id, news.name);
          const result = yield* client.post<{
            firewall: HetznerFirewallData;
          }>("/firewalls", {
            name,
            rules,
            labels: news.labels ?? {},
          });
          return mapFirewall(result.firewall);
        }),
        delete: Effect.fn(function* ({ output }) {
          yield* client.del(`/firewalls/${output.id}`).pipe(
            Effect.catchTag("HetznerApiError", (e) =>
              e.status === 404 ? Effect.void : Effect.fail(e),
            ),
          );
        }),
      };
    }),
  ) satisfies Effect.Effect<unknown, never, Credentials | HttpClient.HttpClient>;
