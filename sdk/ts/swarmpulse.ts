export type TaskState =
  | "SUBMITTED"
  | "IN_PROGRESS"
  | "WAITING_FOR_PEER"
  | "COMPLETED"
  | "FAILED"
  | "BROKEN";

export interface AgentMessage {
  id?: string;
  trace_id: string;
  parent_id?: string;
  task_id?: string;
  source_agent: string;
  target_agent: string;
  content: string;
  tool_name?: string;
  tool_args?: string;
  root_query?: string;
  state?: TaskState;
  waiting_for?: string;
  framework?: "generic" | "langgraph" | "crewai" | "autogen" | "openai-swarm";
  model?: string;
  input_tokens?: number;
  output_tokens?: number;
}

export interface Verdict {
  message_id: string;
  trace_id: string;
  allowed: boolean;
  action: "allow" | "monitor_alert" | "arbitrate" | "kill";
  reason?: string;
  injected_prompt?: string;
  novelty_delta: number;
  chpi: number;
  chpi_delta: number;
  depth: number;
  vector_clock: Record<string, number>;
  loop_detected: boolean;
  deadlock_detected: boolean;
  deadlock_cycle?: string[];
  hallucination_flag: boolean;
  eval_latency_us: number;
}

export interface IngestResponse {
  accepted: number;
  blocked: boolean;
  verdict?: Verdict;
  verdicts: Verdict[];
}

export class SwarmPulseCircuitBreakerError extends Error {
  public readonly verdict: Verdict;

  constructor(verdict: Verdict) {
    super(`swarmpulse blocked transition: ${verdict.reason ?? "circuit breaker tripped"}`);
    this.name = "SwarmPulseCircuitBreakerError";
    this.verdict = verdict;
  }
}

export class SwarmPulseClient {
  private readonly baseUrl: string;

  constructor(baseUrl = "http://localhost:4318") {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
  }

  async emit(message: AgentMessage, raiseOnBlock = true): Promise<IngestResponse> {
    const response = await fetch(`${this.baseUrl}/v1/messages`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(message),
    });

    const data = (await response.json()) as IngestResponse & { error?: string };
    if (response.status === 429 && raiseOnBlock) {
      throw new SwarmPulseCircuitBreakerError(data.verdict ?? data.verdicts?.[0]);
    }
    if (!response.ok && response.status !== 429) {
      throw new Error(`swarmpulse HTTP ${response.status}: ${data.error ?? "request failed"}`);
    }
    return data;
  }
}
