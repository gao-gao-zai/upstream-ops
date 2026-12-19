import { describe, expect, it } from "vitest"
import { strategyRatio } from "../format"

describe("strategyRatio", () => {
  it("keeps a cost-floor repair visible below the configured step", () => {
    expect(strategyRatio(0.139, 2)).toBe("0.139")
    expect(strategyRatio(0.14, 2)).toBe("0.14")
    expect(strategyRatio(0.13999999, 6)).toBe("0.13999999")
    expect(strategyRatio(0.14, 6)).toBe("0.140000")
  })

  it("retains padding and missing value conventions", () => {
    expect(strategyRatio(1)).toBe("1.0000")
    expect(strategyRatio(0, 2)).toBe("0.00")
    expect(strategyRatio(null)).toBe("—")
    expect(strategyRatio(Number.NaN)).toBe("—")
  })
})
