import * as Layer from "effect/Layer";
import * as FetchHttpClient from "effect/unstable/http/FetchHttpClient";
import * as Provider from "../../Provider.ts";
import { CredentialsLive } from "./Credentials.ts";
import { Firewall, FirewallProvider } from "./Firewall.ts";
import { Network, NetworkProvider } from "./Network.ts";
import { Server, ServerProvider } from "./Server.ts";
import { SshKey, SshKeyProvider } from "./SshKey.ts";

export class Providers extends Provider.ProviderCollection<Providers>()(
  "Hetzner.Cloud",
) {}

export type ProviderRequirements = Layer.Services<ReturnType<typeof providers>>;

/**
 * Build a layer that registers all Hetzner Cloud resource providers.
 *
 * @example
 * ```typescript
 * import * as Alchemy from "alchemy";
 * import * as HCloud from "alchemy/Hetzner/Cloud";
 * import * as Layer from "effect/Layer";
 *
 * export default Alchemy.Stack(
 *   "MyStack",
 *   {
 *     providers: HCloud.providers(),
 *     state: Alchemy.localState(),
 *   },
 *   Effect.gen(function* () {
 *     const key = yield* HCloud.SshKey("my-key", {
 *       publicKey: process.env.SSH_PUBLIC_KEY!,
 *     });
 *     const server = yield* HCloud.Server("web", {
 *       serverType: "cx22",
 *       image: "ubuntu-24.04",
 *       sshKeys: [key],
 *     });
 *     return { serverIp: server.publicNet.ipv4?.ip };
 *   }),
 * );
 * ```
 */
export const providers = () =>
  Layer.effect(
    Providers,
    Provider.collection([SshKey, Network, Firewall, Server]),
  ).pipe(
    Layer.provide(
      Layer.mergeAll(
        SshKeyProvider(),
        NetworkProvider(),
        FirewallProvider(),
        ServerProvider(),
      ),
    ),
    Layer.provideMerge(CredentialsLive),
    Layer.provideMerge(FetchHttpClient.layer),
    Layer.orDie,
  );
