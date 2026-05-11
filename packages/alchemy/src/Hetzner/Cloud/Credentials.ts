import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";

export interface CredentialsService {
  readonly token: Redacted.Redacted<string>;
  readonly baseUrl: string;
}

export class Credentials extends Context.Tag("Hetzner.Cloud.Credentials")<
  Credentials,
  CredentialsService
>() {}

export const CredentialsLive = Layer.effect(
  Credentials,
  Effect.gen(function* () {
    const token = yield* Config.redacted("HCLOUD_TOKEN");
    return {
      token,
      baseUrl: "https://api.hetzner.cloud/v1",
    };
  }),
);
