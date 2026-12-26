import type { MarginAggregate, MarginFact } from "./api-types"

type Coverage = Pick<MarginAggregate, "coverage_rate" | "revenue" | "gross_margin_rate">

// Keep the numerator and denominator of the reported margin on the same
// population. A partially billed sample cannot price the unbilled revenue.
export function coveredRevenue(data?: Coverage | null) {
  if (!data || data.gross_margin_rate == null || !(data.coverage_rate > 0 && data.coverage_rate <= 1)) return null
  return data.revenue * data.coverage_rate
}

export function consumptionProfit(data?: Coverage | null, consumption = data?.revenue) {
  if (data?.coverage_rate !== 1 || data.gross_margin_rate == null || consumption == null) return null
  return consumption * data.gross_margin_rate
}

export function reportedCost(fact: Pick<MarginFact, "quality" | "cost">) {
  switch (fact.quality) {
    case "exact":
    case "cost_only_exact":
    case "estimated":
    case "backfilled_estimate":
      return fact.cost
    default:
      return null
  }
}
