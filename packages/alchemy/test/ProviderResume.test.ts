import { expect } from "@alchemy.run/test";
import * as Test from "@alchemy.run/test/Alchemy";
import * as Effect from "effect/Effect";
import { isResolved } from "@/Diff.ts";
import * as Provider from "@/Provider.ts";
import { Resource } from "@/Resource.ts";
import { inMemoryState } from "@/State/index.ts";

interface Watched extends Resource<"Test.Watched", { revision: number }, { revision: number }> {}
const Watched = Resource<Watched>("Test.Watched");
const calls: string[] = [];
const { test } = Test.make({
  state: inMemoryState(),
  providers: Provider.succeed(Watched, {
    diff: ({ news, olds }) =>
      Effect.succeed(
        !isResolved(news) || news.revision !== olds.revision
          ? { action: "update" as const }
          : { action: "noop" as const, resume: olds.revision === 1 },
      ),
    resume: ({ news, output }) =>
      Effect.sync(() => {
        calls.push(`resume ${news.revision} from ${output.revision}`);
      }),
    reconcile: ({ news }) =>
      Effect.sync(() => {
        calls.push(`reconcile ${news.revision}`);
        return news;
      }),
    delete: () => Effect.void,
  }),
});

test.provider(
  "only applying a requested noop resumes process-local work",
  (stack) =>
    Effect.gen(function* () {
      yield* stack.destroy();
      calls.length = 0;
      const revision = (revision: number) => Watched("Watch", { revision });
      yield* stack.deploy(revision(1));
      expect((yield* stack.plan(revision(1))).resources.Watch.action).toBe("noop");
      expect(calls).toEqual(["reconcile 1"]);
      yield* stack.deploy(revision(1));
      yield* stack.deploy(revision(2));
      yield* stack.deploy(revision(2));
      expect(calls).toEqual(["reconcile 1", "resume 1 from 1", "reconcile 2"]);
      yield* stack.destroy();
    }),
  { tags: ["unit", "local"] },
);
