import { inngest } from "./inngest";
import { randomUUID } from "node:crypto";
import {
  agentState,
  getRun,
  goalSatisfied,
  recordDecision,
  recordToolAction,
  setIteration,
  setRun,
  getProposal,
  proposeAction,
  staleProposal,
} from "./agent-data";
import { chooseAction, writeReport } from "./agent-brain";
import { checkoutServiceUrl } from "./observe";
import { write } from "node:fs";
import { logAgentActivity } from "./agent-log";
import { actionPolicy } from "./tool-policy";
import { ActionName } from "../shared/types";
import { environments } from "./schema";

async function executeAction(
  environmentId: string,
  runId: string,
  actionId: string,
  name: ActionName,
  expectedVersion?: number,
) {
  const input = expectedVersion === undefined ? {} : { expectedVersion };
  await logAgentActivity(environmentId, runId, "act", `Calling ${name}`, {
    actionId,
    input,
  });

  try {
    const response = await fetch(`${checkoutServiceUrl}/operations`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        actionId,
        name,
        ...input,
      }),
    });

    const result = await response.json();
    if (!response.ok)
      throw new Error(String(result.error || "Tool call failed"));
    if (result.stale !== true) {
      await recordToolAction(
        environmentId,
        runId,
        actionId,
        name,
        input,
        result,
      );
    }
    return result;
  } catch (e: any) {
    await logAgentActivity(
      environmentId,
      runId,
      "act",
      `${name} attempt failed`,
      {
        actionId,
        error: e.message ?? String(e),
      },
    );
    throw e;
  }
}

// The alert intake has already opened an incident. Build its harness here.
export const incidentAgent = inngest.createFunction(
  {
    id: "incident-agent",
    name: "Checkout incident agent",
    triggers: { event: "incident/opened" },
  },
  async ({ event, step }) => {
    const { environmentId, runId, instanceId } = event.data;

    const run = await getRun(runId);
    if (
      run.instanceId !== instanceId ||
      ["completed", "failed", "cancelled", "escalated", "superseded"].includes(
        run.status,
      )
    ) {
      return;
    }

    for (let cycle = 1; cycle <= 24; cycle++) {
      const current = await getRun(runId);
      if (
        [
          "completed",
          "failed",
          "cancelled",
          "escalated",
          "superseded",
        ].includes(current.status)
      ) {
        return;
      }

      const state = await step.run(`observer-state-${cycle}`, () =>
        agentState(environmentId, runId),
      );

      if (goalSatisfied(state, run.goalCondition)) {
        const report = await step.run(`write-report-${cycle}`, () =>
          writeReport(run.goal, state),
        );

        await step.run(`complete-run-${cycle}`, () =>
          setRun(runId, "completed", null, report),
        );
        return { report };
      }

      const decision = await step.run(`choose-action-${cycle}`, () =>
        chooseAction(run.goal, state),
      );

      await step.run(`set-iteration-${cycle}`, () =>
        setIteration(runId, cycle),
      );

      await step.run(`record-decision-${cycle}`, () =>
        recordDecision(
          environmentId,
          runId,
          cycle,
          decision.action,
          decision.reason,
        ),
      );

      if (
        decision.action === "wait" ||
        decision.action === "request_help" ||
        (decision.action === "complete" && run.goalCondition)
      ) {
        if (decision.action === "complete") {
          await step.run(`reject-completion-${cycle}`, () =>
            logAgentActivity(
              environmentId,
              runId,
              "human",
              "Completion blocked by configured goal condition",
            ),
          );
        }
        if (decision.action === "request_help") {
          await step.run(`defer-help-${cycle}`, () =>
            logAgentActivity(
              environmentId,
              runId,
              "human",
              "Help is not ready yet",
              { question: decision.detail },
            ),
          );
        }
        await step.run(`wait-status-${cycle}`, () => {
          return setRun(
            runId,
            "waiting",
            decision.action === "request_help"
              ? "Help is not added yet"
              : decision.action === "wait"
                ? decision.reason
                : "Recovery not added yet",
          );
        });

        let check = 0;
        while (true) {
          const latest = await step.run(
            `read-event-sequence-${cycle}-${check}`,
            () => getRun(runId),
          );

          if (
            [
              "completed",
              "failed",
              "cancelled",
              "escalated",
              "superseded",
            ].includes(latest.status)
          ) {
            return;
          }

          if (latest.eventSequence > state.eventSequence) {
            break;
          }
          check++;
          await step.waitForEvent(`wait-for-service-${cycle}-${check}`, {
            event: "incident/updated",
            if: `async.data.runId == "${runId}"`,
            timeout: "10s",
          });
        }
        continue;
      }

      if (decision.action === "complete") {
        const report = await step.run(`write-report-${cycle}`, () =>
          writeReport(run.goal, state),
        );
        await step.run(`complete-run-${cycle}`, () =>
          setRun(runId, "completed", null, report),
        );
        return { report };
      }

      const actionId = `${runId}:${randomUUID()}`;
      const policy = actionPolicy[decision.action];

      if (policy === "approval") {
        const input = { expectedVersion: state.world.version };
        const proposalId = await step.run(
          `propose-action-${cycle}`,
          async () => {
            const proposal = await proposeAction(
              environmentId,
              runId,
              actionId,
              decision.action,
              input,
            );
            return proposal.id;
          },
        );

        let proposal = await step.run(`read-human-${cycle}`, () =>
          getProposal(proposalId),
        );

        let check = 0;
        while (proposal.status == "pending") {
          check++;
          await step.waitForEvent(`wait-for-human-${cycle}`, {
            event: "agent/approval.decided",
            if: `async.data.proposalId == "${proposalId}"`,
            timeout: "10s",
          });
          proposal = await step.run(
            `reconcile-human-cycle-${cycle}-${check}`,
            () => getProposal(proposalId),
          );
        }
        if (proposal.status != "approved") {
          await step.run(`stop-after-human-${cycle}`, () =>
            setRun(runId, "escalated", `Human decision: ${proposal.status}`),
          );
          return;
        }

        const fresh = await step.run(`recheck-approved-state-${cycle}`, () =>
          agentState(environmentId, runId),
        );

        if (fresh.world.version !== input.expectedVersion) {
          await step.run(`invalidate-approval-${cycle}`, () =>
            staleProposal(proposalId),
          );
          continue;
        }
      }

      const result = await step.run(`execute-action-${cycle}`, () => {
        return executeAction(
          environmentId,
          runId,
          actionId,
          decision.action,
          policy === "read" ? undefined : state.world.version,
        );
      });

      if (result.stale === true) {
        await step.run(`stale-action-${cycle}`, () =>
          logAgentActivity(
            environmentId,
            runId,
            "act",
            "Action rejected becuase service state changed",
            result,
          ),
        );
        continue;
      }
    }
  },
);
