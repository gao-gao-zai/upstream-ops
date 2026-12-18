import { useEffect, useRef } from 'react'
import QRCode from 'qrcode'

export function RechargeQRCode({ value, label }: { value: string; label: string }) {
  const canvas = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    if (canvas.current) void QRCode.toCanvas(canvas.current, value, { width: 220, margin: 1 })
  }, [value])
  return <canvas ref={canvas} aria-label={label} role="img" className="rounded bg-white p-2" />
}
