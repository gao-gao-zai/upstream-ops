import { apiFetch } from "@/lib/api";
import type { StrategyExecution } from "@/lib/api-types";

interface NativeStrategyCommand {
  body: string;
  recovery: boolean;
  action_id: number;
  run_id?: number;
  pricing?: boolean;
  override?: boolean;
}

// Preparation returns the durable original body for an unfinished command.
// Each POST goes through nativeFetch's existing host security proof flow.
export async function executeNativeRouting(planId: number, actionId?: number, reason?: string) {
  const query = actionId ? `?action_id=${actionId}` : "";
  const command = await apiFetch<NativeStrategyCommand>(
    `/strategy/plans/${planId}/${reason === undefined ? "native-command" : "native-override-command"}${query}`,
  );
  const selection = command.action_id ? `?action_id=${command.action_id}` : "";
  let operation = command.pricing
    ? command.recovery
      ? "native-pricing-recover"
      : "native-pricing-execute"
    : command.recovery
      ? "native-recover"
      : "native-execute";
  let body = command.body;
  if (command.override) {
    const prefix = command.pricing ? "native-pricing-override" : "native-override";
    operation = `${prefix}-${command.recovery ? "recover" : "execute"}`;
    if (!command.recovery) {
      if (!reason?.trim()) throw new Error("请填写人工确认理由");
      body = JSON.stringify({ command: JSON.parse(command.body), reason: reason.trim() });
    }
  }
  const result = await apiFetch<StrategyExecution>(
    `/strategy/plans/${planId}/${operation}${selection}`,
    { method: "POST", body },
  );
  if (result.status !== "applied") {
    throw new Error(result.error_message || "执行回执已记录，请重新评估");
  }
  return result;
}
