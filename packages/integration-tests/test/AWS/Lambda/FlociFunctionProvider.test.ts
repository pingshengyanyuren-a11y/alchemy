import { FlociFunctionProvider } from "@alchemy.run/aws/Lambda/FlociFunctionProvider";
import { Function } from "@alchemy.run/aws/Lambda/Function";
import { makeFunctionBundler } from "@alchemy.run/aws/Lambda/FunctionBundle";
import { DockerLive } from "@alchemy.run/docker/Docker";
import { expect, it } from "@alchemy.run/test";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { AlchemyContext } from "alchemy/AlchemyContext";
import { ArtifactStore, createArtifactStore } from "alchemy/Artifacts";
import { Provider } from "alchemy/Provider";
import { Stack } from "alchemy/Stack";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";

it.live(
  "floci resumes unchanged Lambdas and plans updates for missing or changed code",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const dir = yield* fs.makeTempDirectoryScoped();
      const main = `${dir}/index.mjs`;
      yield* fs.writeFileString(main, "export const handler = () => 1");
      const { identityHash } = yield* (yield* makeFunctionBundler).prebuiltCode(main);
      const started = yield* Deferred.make<void>();
      const stop = yield* Deferred.make<void>();
      const swapped = yield* Deferred.make<void>();
      let sha: string | undefined = "deployed";
      const requests: string[] = [];
      const fetch = (async (input, init) => {
        const url = new URL(input instanceof Request ? input.url : input);
        expect(url.hostname).toBe("localhost");
        if (url.pathname.startsWith("/_floci/")) return new Response("");
        requests.push(`${init?.method} ${url.pathname}`);
        if (url.pathname === "/") {
          return new Response(
            "<ListAllMyBucketsResult><Buckets><Bucket><Name>assets</Name></Bucket></Buckets></ListAllMyBucketsResult>",
          );
        }
        if (url.searchParams.has("tagging")) {
          return new Response(
            "<Tagging><TagSet><Tag><Key>alchemy::assets-bucket</Key><Value>true</Value></Tag></TagSet></Tagging>",
          );
        }
        if (init?.method === "PUT") {
          if (url.pathname.endsWith("/code")) {
            Deferred.doneUnsafe(swapped, Effect.void);
            return Response.json({});
          }
          return new Response("");
        }
        return sha === undefined
          ? Response.json(
              { __type: "ResourceNotFoundException", message: "gone" },
              { status: 404, headers: { "x-amzn-errortype": "ResourceNotFoundException" } },
            )
          : Response.json({ Configuration: { FunctionName: "fn", CodeSha256: sha } });
      }) as typeof globalThis.fetch;
      const services = Layer.mergeAll(
        Layer.succeed(Stack, {
          name: "test",
          stage: "dev",
          resources: {},
          bindings: {},
          actions: {},
        }),
        Layer.sync(ArtifactStore, createArtifactStore),
        Layer.succeed(AlchemyContext, { dotAlchemy: dir, dev: true, adopt: false }),
        FetchHttpClient.layer,
        Layer.succeed(FetchHttpClient.Fetch, fetch),
        ConfigProvider.layer(ConfigProvider.fromUnknown({ ALCHEMY_FLOCI_EXTERNAL: "1" })),
        Layer.succeed(FileSystem.FileSystem, {
          ...fs,
          watch: () =>
            Stream.fromEffect(
              Deferred.succeed(started, undefined).pipe(Effect.andThen(Deferred.await(stop))),
            ).pipe(Stream.drain),
        }),
        DockerLive,
      );
      yield* Effect.gen(function* () {
        const provider = yield* Provider<Function>(Function.Type);
        const news = { main, bundle: false } as const;
        const output = {
          functionName: "fn",
          functionArn: "arn",
          qualifiedArn: "arn",
          functionUrl: undefined,
          roleName: "role",
          roleArn: "roleArn",
          code: { hash: identityHash },
          codeSha256: "deployed",
        };
        const input = {
          id: "Fn",
          fqn: "Fn",
          instanceId: "instance",
          news,
          olds: news,
          output,
          oldBindings: [],
          newBindings: [],
        };
        const diff = provider.diff!;
        expect(yield* diff({ ...input, news: { ...news, functionName: "changed" } })).toMatchObject(
          { action: "replace" },
        );
        expect(yield* diff({ ...input, news: { ...news, memorySize: 512 } })).toEqual({
          action: "update",
        });
        expect(
          yield* diff({ ...input, newBindings: [{ sid: "env", data: { env: { KEY: "value" } } }] }),
        ).toEqual({ action: "update" });
        expect(yield* diff({ ...input, output: { ...output, codeSha256: undefined } })).toEqual({
          action: "update",
        });
        const image = { architecture: "x86_64" as const, image: { uri: "registry/repo:latest" } };
        expect(yield* diff({ ...input, news: image, olds: image })).toEqual({ action: "update" });
        expect(requests).toEqual([]);
        sha = undefined;
        expect(yield* diff(input)).toEqual({ action: "update" });
        sha = "drifted";
        expect(yield* diff(input)).toEqual({ action: "update" });
        sha = "deployed";
        expect(yield* diff(input)).toEqual({ action: "noop", resume: true });
        expect(yield* Deferred.isDone(started)).toBe(false);
        yield* provider.resume!({ ...input, bindings: [] });
        yield* Deferred.await(started).pipe(Effect.timeout("3 seconds"));
        expect(yield* diff(input)).toEqual({ action: "noop" });
        expect(requests).toEqual(Array(3).fill("GET /2015-03-31/functions/fn"));

        // End the loop, edit the prebuilt directory offline, then resume.
        yield* Deferred.succeed(stop, undefined);
        const restart = yield* diff(input).pipe(
          Effect.repeat({
            while: (decision) => decision?.action === "noop" && !decision.resume,
            schedule: Schedule.spaced("10 millis"),
            times: 5,
          }),
        );
        expect(restart).toEqual({ action: "noop", resume: true });
        expect(requests).toEqual(Array(4).fill("GET /2015-03-31/functions/fn"));
        yield* fs.writeFileString(main, "export const handler = () => 2");
        yield* provider.resume!({ ...input, bindings: [] });
        yield* Deferred.await(swapped).pipe(Effect.timeout("3 seconds"));
        expect(requests.filter((r) => r.startsWith("PUT"))).toEqual([
          "PUT /assets/lambda/dev/fn.zip",
          "PUT /2015-03-31/functions/fn/code",
        ]);
      }).pipe(Effect.provide(FlociFunctionProvider().pipe(Layer.provide(services))));
    }).pipe(Effect.provide(NodeServices.layer)),
  { tags: ["unit", "local"] },
);
