import { expect, it, vi } from "vitest";

const local = vi.hoisted(() => ({
  url: process.env["SGI_SFS_WIRE_URL"] ?? "",
  owner: process.env["SGI_SFS_WIRE_OWNER"] ?? "",
  present: process.env["SGI_SFS_WIRE_PRESENT"] ?? "",
  absent: process.env["SGI_SFS_WIRE_ABSENT"] ?? "",
  missing: process.env["SGI_SFS_WIRE_MISSING"] ?? "",
  token: process.env["SGI_SFS_WIRE_TOKEN"] ?? "",
}));

vi.mock(import("~/lib/env.server"), async (original) => {
  const { env } = await original();
  return {
    env: {
      ...env,
      NOSTRMASH_BASE_URL: local.url,
      NOSTRMASH_RELATIONSHIP_WITNESS_TOKEN: local.token,
    },
  };
});

import {
  checkAudienceMembership,
  readFollowWitnessStep,
  revalidateFollowWitnesses,
} from "~/features/nostr/relationship-evidence.server";

it("revalidates signed SFS witnesses before and after canonical changes", async () => {
  expect(new URL(local.url).hostname).toBe("127.0.0.1");
  const authors = [local.present, local.absent, local.missing];
  const pairs = authors.map((follower_pubkey) => ({
    follower_pubkey,
    followed_pubkey: local.owner,
  }));
  const deadline = () => performance.now() + 8000;
  await expect(checkAudienceMembership(local.owner, authors, "incoming")).resolves.toEqual({
    present: [local.present],
    absent: [local.absent],
    unknown: [local.missing],
  });
  const first = await readFollowWitnessStep(pairs, deadline());
  expect(first.witnesses.map(({ status }) => status)).toEqual(["present", "absent"]);
  const initial = await revalidateFollowWitnesses(first.witnesses, deadline());
  expect(Number.isFinite(Date.parse(initial.asOf))).toBe(true);
  expect(initial.invalidIndices).toEqual([]);

  const accept = await fetch(`${local.url}/fixture/accept`, {
    method: "POST",
    signal: AbortSignal.timeout(2000),
  });
  expect(accept.status).toBe(204);
  const ahead = await revalidateFollowWitnesses(first.witnesses, deadline());
  expect(ahead.invalidIndices).toEqual([0, 1]);
  await expect(checkAudienceMembership(local.owner, authors, "incoming")).resolves.toEqual({
    present: [],
    absent: [],
    unknown: authors,
  });

  const derive = await fetch(`${local.url}/fixture/derive`, {
    method: "POST",
    signal: AbortSignal.timeout(2000),
  });
  expect(derive.status).toBe(204);
  await expect(checkAudienceMembership(local.owner, authors, "incoming")).resolves.toEqual({
    present: [local.absent],
    absent: [local.present],
    unknown: [local.missing],
  });
  const refreshed = await readFollowWitnessStep(pairs, deadline());
  expect(refreshed.witnesses.map(({ status }) => status)).toEqual(["absent", "present"]);
  expect(refreshed.witnesses.map(({ source_event_id }) => source_event_id))
    .not.toEqual(first.witnesses.map(({ source_event_id }) => source_event_id));
  expect((await revalidateFollowWitnesses(refreshed.witnesses, deadline())).invalidIndices).toEqual([]);
});
