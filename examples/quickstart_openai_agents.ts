import { SwarmPulseClient, SwarmPulseCircuitBreakerError } from "../sdk/ts/swarmpulse";

const client = new SwarmPulseClient("http://localhost:4318");

async function main() {
  try {
    const res = await client.emit({
      trace_id: "swarm-ts-quickstart-1",
      source_agent: "TriageAgent",
      target_agent: "CodeReviewer",
      root_query: "Verify PostgreSQL connection pool leak patch",
      content: "Transferring PR #418 diff to CodeReviewer for lock safety inspection.",
      framework: "openai-swarm",
      model: "gpt-4o",
    });
    console.log("Action:", res.verdicts[0].action, "CHPI:", res.verdicts[0].chpi);
  } catch (err) {
    if (err instanceof SwarmPulseCircuitBreakerError) {
      console.error("SwarmPulse blocked transition:", err.verdict.reason);
    }
  }
}

main();
