import { expect, it, vi } from "vitest";

const local = vi.hoisted(() => ({
  url: process.env["SGI_SFS_WIRE_URL"] ?? "",
  owner: process.env["SGI_SFS_WIRE_OWNER"] ?? "",
  present: process.env["SGI_SFS_WIRE_PRESENT"] ?? "",
  absent: process.env["SGI_SFS_WIRE_ABSENT"] ?? "",
  missing: process.env["SGI_SFS_WIRE_MISSING"] ?? "",
  token: process.env["SGI_SFS_WIRE_TOKEN"] ?? "",
  large: (process.env["SGI_SFS_WIRE_LARGE"] ?? "").split(","),
  expectedFollowers: Number(process.env["SGI_SFS_WIRE_FOLLOWERS"] ?? 0),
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

import { verifyGiveawayParticipants } from "~/features/giveaway/giveaway-relationship-checkpoint.server";
import { processOneGiveawayRelationshipJob } from "~/features/giveaway/giveaway-relationship-work.server";
import { prisma } from "~/lib/prisma.server";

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
  await expect(
    checkAudienceMembership(local.owner, authors, "incoming"),
  ).resolves.toEqual({
    present: [local.present],
    absent: [local.absent],
    unknown: [local.missing],
  });
  const first = await readFollowWitnessStep(pairs, deadline());
  expect(first.witnesses.map(({ status }) => status)).toEqual([
    "present",
    "absent",
  ]);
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
  await expect(
    checkAudienceMembership(local.owner, authors, "incoming"),
  ).resolves.toEqual({
    present: [],
    absent: [],
    unknown: authors,
  });

  const derive = await fetch(`${local.url}/fixture/derive`, {
    method: "POST",
    signal: AbortSignal.timeout(2000),
  });
  expect(derive.status).toBe(204);
  await expect(
    checkAudienceMembership(local.owner, authors, "incoming"),
  ).resolves.toEqual({
    present: [local.absent],
    absent: [local.present],
    unknown: [local.missing],
  });
  const refreshed = await readFollowWitnessStep(pairs, deadline());
  expect(refreshed.witnesses.map(({ status }) => status)).toEqual([
    "absent",
    "present",
  ]);
  expect(
    refreshed.witnesses.map(({ source_event_id }) => source_event_id),
  ).not.toEqual(first.witnesses.map(({ source_event_id }) => source_event_id));
  expect(
    (await revalidateFollowWitnesses(refreshed.witnesses, deadline()))
      .invalidIndices,
  ).toEqual([]);
});

it("continues a durable giveaway without automatically previewing or locking", async () => {
  const step = 200;
  expect(local.large).toHaveLength(2001);
  const known = await checkAudienceMembership(
    local.owner,
    local.large.slice(0, 2),
    "incoming",
  );
  expect(known.present).toHaveLength(1);
  const user = await prisma.user.create({
    data: { npub: `wire-giveaway-${crypto.randomUUID()}` },
  });
  const giveaway = await prisma.giveaway.create({
    data: {
      userId: user.id,
      scopeType: "SINGLE_POST",
      scopeReference: {},
      engagementTypes: ["REACTION"],
      winnerCount: 1,
    },
  });
  const idempotencyKey = `giveaway-relationship-${giveaway.id}`;
  try {
    await expect(
      verifyGiveawayParticipants(giveaway, local.owner, local.large, {
        background: true,
      }),
    ).rejects.toMatchObject({
      unknownCount: local.large.length,
      issue: { reason: "checkpoint_background" },
    });
    await processOneGiveawayRelationshipJob();

    const inProgress = await prisma.outboxEvent.findUniqueOrThrow({
      where: { idempotencyKey },
    });
    expect(inProgress.processingLockId).toBeNull();
    expect(inProgress.nextAttemptAt).toBeInstanceOf(Date);
    await expect(
      verifyGiveawayParticipants(giveaway, local.owner, local.large, {
        background: true,
      }),
    ).rejects.toMatchObject({
      unknownCount: local.large.length - step,
      issue: { reason: "checkpoint_background" },
    });

    for (let processed = step; processed < local.large.length; processed += step) {
      // Make each scheduled step due in the fixture. The worker still acquires
      // its own lease and resumes from the saved cursor in PostgreSQL.
      await prisma.outboxEvent.update({
        where: { id: inProgress.id },
        data: { nextAttemptAt: new Date(0) },
      });
      await processOneGiveawayRelationshipJob();
    }
    await expect(
      prisma.outboxEvent.findUnique({ where: { idempotencyKey } }),
    ).resolves.toBeNull();
    await expect(
      prisma.giveaway.findUnique({ where: { id: giveaway.id } }),
    ).resolves.toMatchObject({
      status: "DRAFT",
      winnerSnapshot: null,
      lockedAt: null,
    });

    const decision = await verifyGiveawayParticipants(
      giveaway,
      local.owner,
      local.large,
      { background: true },
    );
    expect(decision.followers.size).toBe(local.expectedFollowers);
    expect(decision.followers.has(known.present[0]!)).toBe(true);
    expect(decision.asOf).toEqual(expect.any(String));
  } finally {
    await prisma.outboxEvent.deleteMany({ where: { idempotencyKey } });
    await prisma.user.delete({ where: { id: user.id } });
  }
});
