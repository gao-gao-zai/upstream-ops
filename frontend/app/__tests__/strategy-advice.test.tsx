import { act, cleanup, fireEvent, render, screen } from "@testing-library/react"
import { afterEach, expect, it, vi } from "vitest"
import type { V2Advice } from "@/lib/api-types"
import { StrategyAdvice } from "../strategy-advice"

const props = {
  policy: { enabled: true, version: 37, ratio_precision: 2 },
  labels: { rebalance: "重新分配流量" },
  error: false,
}

function sample(): V2Advice {
  return {
    status: "ready", policy_version: 37, plan_id: 16, downstream_id: 1,
    observed_at: new Date().toISOString(), valid_until: new Date(Date.now() + 60000).toISOString(),
    execution_since_observation: true, omitted_groups: 2,
    groups: [
      {
        group: "Group A", decision_kind: "rebalance", model_check: false,
        current_primary: [1, 2], current_ratio: 0.139, current_margin: 0.11,
        proposal: {
          channels: [1, 2], weights: [6000, 4000], first_share_range: [0.5999, 0.6],
          ratio: 0.14, minimum_ratio: 0.14, proposed_margin: 0.2, worst_margin: 0.1,
          pairs_checked: 32, search_complete: false,
        },
      },
      { group: "单路", decision_kind: "blocked", model_check: true, blocked_reason: "找不到第二条可接管的路线" },
    ],
  }
}

afterEach(() => {
  cleanup()
  vi.useRealTimers()
})

it("compares the two routes locally without offering a command or a fallback for blocked groups", () => {
  render(<StrategyAdvice {...props} advice={sample()} />)
  expect(screen.getByText("0.139 → 0.14")).toBeVisible()
  expect(screen.getByText("#1 W6000 · #2 W4000")).toBeVisible()
  expect(screen.getByText(/已检查 32 对.*未穷尽/)).toBeVisible()
  expect(screen.getByText(/未验证逐模型覆盖/)).toBeVisible()
  expect(screen.getByText(/执行前的推演/)).toBeVisible()
  expect(screen.getByText(/另有 2 个分组/)).toBeVisible()
  expect(screen.queryByRole("button")).toBeNull()
  fireEvent.change(screen.getByRole("searchbox"), { target: { value: "单路" } })
  expect(screen.getByText("找不到第二条可接管的路线")).toBeVisible()
  expect(screen.queryByText("Group A")).toBeNull()
  expect(screen.queryByRole("button")).toBeNull()
})

it("does not show cached suggestions after a policy change, a read error or a missing evaluation", () => {
  const advice = sample()
  const view = render(<StrategyAdvice {...props} />)
  expect(screen.getByRole("status")).toHaveTextContent("历史计划不会补算")
  view.rerender(<StrategyAdvice {...props} advice={{ ...advice, policy_version: 36 }} />)
  expect(screen.getByRole("status")).toHaveTextContent("基线已变化")
  expect(screen.queryByText("Group A")).toBeNull()
  view.rerender(<StrategyAdvice {...props} advice={advice} error />)
  expect(screen.queryByText("Group A")).toBeNull()
})

it("expires the visible comparison even while the tab is idle", () => {
  vi.useFakeTimers()
  render(<StrategyAdvice {...props} advice={sample()} />)
  expect(screen.getByText("Group A")).toBeVisible()
  act(() => { vi.advanceTimersByTime(60001) })
  expect(screen.queryByText("Group A")).toBeNull()
  expect(screen.getByRole("status")).toHaveTextContent("已过期")
})
