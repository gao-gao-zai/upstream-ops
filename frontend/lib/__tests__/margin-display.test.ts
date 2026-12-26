import { expect, it } from "vitest"
import { consumptionProfit, coveredRevenue, reportedCost } from "../margin-display"

it("keeps the margin on its billed revenue and never projects partial coverage", () => {
  const data = { revenue: 200, coverage_rate: 0.5, gross_margin_rate: 0.2 }
  expect(coveredRevenue(data)).toBe(100)
  expect(consumptionProfit(data)).toBeNull()
  expect(consumptionProfit(data, 250)).toBeNull()
  expect(consumptionProfit({ ...data, coverage_rate: 1 }, 250)).toBe(50)
  expect(consumptionProfit({ ...data, coverage_rate: 1, gross_margin_rate: 0 })).toBe(0)
  expect(coveredRevenue({ ...data, coverage_rate: 0, gross_margin_rate: null })).toBeNull()
  expect(coveredRevenue(undefined)).toBeNull()
})

it("distinguishes a real zero charge from a missing amount", () => {
  expect(reportedCost({ quality: "exact", cost: 0 })).toBe(0)
  expect(reportedCost({ quality: "cost_only_exact", cost: 3 })).toBe(3)
  expect(reportedCost({ quality: "estimated", cost: 10 })).toBe(10)
  expect(reportedCost({ quality: "backfilled_estimate", cost: 2 })).toBe(2)
  expect(reportedCost({ quality: "incomplete", cost: 0 })).toBeNull()
  expect(reportedCost({ quality: "unavailable", cost: 0 })).toBeNull()
})
