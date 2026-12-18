"use client";

import { zodResolver } from "@hookform/resolvers/zod";
import { useCallback, useEffect, useState } from "react";
import { useForm } from "react-hook-form";
import { toast } from "sonner";
import { z } from "zod";

import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { useConfirm } from "@/components/ui/confirm-dialog";
import { Field, FieldError, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { useAuth } from "@/lib/auth-context";
import { apiFetch } from "@/lib/api";
import type {
  NativeGroupRatioResult,
  NativeGroupRatioState,
  NativeTemporaryRatioResult,
  TemporaryGroupRatio,
} from "@/lib/api-types";
import { formatRatio } from "@/lib/format";

const schema = z.object({
  threshold: z
    .string()
    .refine((value) => value.trim() === "" || Number.isFinite(Number(value)), "请输入有效的利润率"),
  expires: z
    .string()
    .refine(
      (value) => value === "" || Number.isFinite(Date.parse(value)),
      "结束时间须晚于当前时间，且在 30 天以内",
    ),
  ratio: z
    .string()
    .trim()
    .min(1, "请输入倍率")
    .refine(
      (value) => Number.isFinite(Number(value)) && Number(value) > 0 && Number(value) <= 1000000,
      "倍率必须大于 0 且不超过 1000000",
    ),
});

interface Props {
  group: string;
  temporary?: boolean;
  legacy?: TemporaryGroupRatio;
  onClose: () => void;
  onUpdated: () => void;
}

export function NativeGroupRatioControl(props: Props) {
  const [current, setCurrent] = useState<NativeGroupRatioState | null>(null);
  const [lease, setLease] = useState<TemporaryGroupRatio | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [command, setCommand] = useState<string | null>(null);
  const { confirm, dialog } = useConfirm();
  const form = useForm<z.infer<typeof schema>>({
    resolver: zodResolver(schema),
    defaultValues: { ratio: "", threshold: "", expires: "" },
  });
  const reset = form.reset;
  const saving = form.formState.isSubmitting;
  const read = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true);
      setError("");
      try {
        const value = await apiFetch<NativeGroupRatioState>("/downstream/group-ratio-control", {
          signal,
        });
        if (signal?.aborted) return;
        if (!Object.hasOwn(value.group_ratios, props.group))
          throw new Error("该分组没有显式倍率，请在 NewAPI 分组设置中配置");
        setCurrent(value);
        const entries = props.temporary
          ? await apiFetch<TemporaryGroupRatio[]>("/downstream/temporary-group-ratios", { signal })
          : [];
        if (signal?.aborted) return;
        const active =
          entries.find((entry) => entry.group === props.group && entry.native_lease_id) ?? null;
        setLease(active);
        reset({
          ratio: String(value.group_ratios[props.group]),
          threshold: active?.margin_threshold == null ? "" : String(active.margin_threshold * 100),
          expires: active?.expires_at
            ? new Date(
                Date.parse(active.expires_at) -
                  new Date(active.expires_at).getTimezoneOffset() * 60000,
              )
                .toISOString()
                .slice(0, 16)
            : "",
        });
        setCommand(null);
      } catch (err) {
        if (!signal?.aborted) {
          setCurrent(null);
          setError(err instanceof Error ? err.message : "读取倍率失败");
        }
      } finally {
        if (!signal?.aborted) setLoading(false);
      }
    },
    [props.group, props.temporary, reset],
  );
  useEffect(() => {
    const controller = new AbortController();
    void read(controller.signal);
    return () => controller.abort();
  }, [read]);

  const send = async (values: z.infer<typeof schema>, cancel = false) => {
    if (!current || loading) return;
    const recovery = command !== null;
    if (
      props.temporary &&
      !recovery &&
      !cancel &&
      values.expires &&
      (Date.parse(values.expires) <= Date.now() ||
        Date.parse(values.expires) > Date.now() + 30 * 86400000)
    ) {
      form.setError("expires", { message: "结束时间须晚于当前时间，且在 30 天以内" });
      return;
    }
    const body =
      command ??
      JSON.stringify({
        command_id: crypto.randomUUID(),
        ...(props.temporary
          ? {
              operation: cancel ? "cancel" : "apply",
              group: props.group,
              expected_version: current.version,
              ...(cancel
                ? { lease_id: lease?.native_lease_id }
                : {
                    ratio: Number(values.ratio),
                    ...(props.legacy &&
                    !props.legacy.native_lease_id &&
                    current.group_ratios[props.group] === props.legacy.temporary_ratio
                      ? { original_ratio: props.legacy.original_ratio }
                      : {}),
                    ...(values.threshold.trim() === ""
                      ? {}
                      : { margin_threshold: Number(values.threshold) / 100 }),
                    ...(values.expires === ""
                      ? {}
                      : { expires_at: new Date(values.expires).toISOString() }),
                  }),
            }
          : {
              group_ratios: {
                expected_version: current.version,
                values: { [props.group]: Number(values.ratio) },
              },
            }),
      });
    if (
      !recovery &&
      !(await confirm({
        title: props.temporary
          ? cancel
            ? "确认恢复原收费倍率"
            : "确认临时收费倍率"
          : "确认调整分组收费倍率",
        description: props.temporary
          ? `${props.group}：${formatRatio(current.group_ratios[props.group])} → ${formatRatio(cancel ? (lease?.original_ratio ?? 1) : Number(values.ratio))}。恢复基线 ${formatRatio(lease?.original_ratio ?? (props.legacy && current.group_ratios[props.group] === props.legacy.temporary_ratio ? props.legacy.original_ratio : current.group_ratios[props.group]))}；${cancel ? "立即恢复" : "按结束时间或利润率条件恢复"}，人工改过倍率后不覆盖。需通过 NewAPI 安全验证。`
          : `${props.group}：${formatRatio(current.group_ratios[props.group])} → ${formatRatio(Number(values.ratio))}。影响该分组后续请求的收费；持续生效，需通过 NewAPI 安全验证。`,
      }))
    )
      return;
    setCommand(body);
    setError("");
    try {
      const result = await apiFetch<NativeGroupRatioResult | NativeTemporaryRatioResult>(
        props.temporary
          ? recovery
            ? "/downstream/native-temporary-ratio-recover"
            : "/downstream/native-temporary-ratio"
          : recovery
            ? "/downstream/group-ratio-recover"
            : "/downstream/group-ratio-control",
        { method: props.temporary ? "POST" : "PATCH", body },
      );
      props.onUpdated();
      if (!result.committed) {
        setError("原命令未提交，已取消。请重新读取后再次确认调整。");
      } else if (!result.verified) {
        setError("原命令已提交，但倍率后来发生变化。请重新读取，当前设置不会被覆盖。");
      } else if (!result.cache_synced) {
        setError("倍率已保存，缓存同步尚未确认。请恢复命令确认结果。");
      } else {
        toast.success("分组收费倍率已保存");
        props.onClose();
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "倍率结果尚未确认");
    }
  };
  const submit = form.handleSubmit((values) => send(values));

  return (
    <>
      <Sheet
        open
        onOpenChange={(open) => {
          if (!open && !saving) props.onClose();
        }}
      >
        <SheetContent className="w-full overflow-y-auto sm:max-w-md">
          <SheetHeader>
            <SheetTitle>{props.temporary ? "临时分组收费倍率" : "分组收费倍率"}</SheetTitle>
            <SheetDescription>
              {props.group} ·{" "}
              {props.temporary
                ? "结束时间最长 30 天，自动恢复授权有效 31 天；授权过期后需重新确认。"
                : "修改 NewAPI 分组收费倍率，持续生效。上游供应商倍率保持原值。"}
            </SheetDescription>
          </SheetHeader>
          <form onSubmit={submit} className="flex flex-1 flex-col gap-4 px-4">
            {loading && <p role="status">正在读取当前倍率…</p>}
            <Field data-invalid={!!form.formState.errors.ratio}>
              <FieldLabel htmlFor="native-group-ratio">收费倍率</FieldLabel>
              <Input
                id="native-group-ratio"
                inputMode="decimal"
                {...form.register("ratio")}
                disabled={loading || saving || !!command || !current}
                aria-invalid={!!form.formState.errors.ratio}
              />
              <FieldError>{form.formState.errors.ratio?.message}</FieldError>
            </Field>
            {props.temporary && (
              <>
                <Field>
                  <FieldLabel htmlFor="native-temporary-margin">
                    利润率低于（%，留空不启用）
                  </FieldLabel>
                  <Input
                    id="native-temporary-margin"
                    {...form.register("threshold")}
                    disabled={loading || saving || !!command || !current}
                  />
                  <FieldError>{form.formState.errors.threshold?.message}</FieldError>
                </Field>
                <Field>
                  <FieldLabel htmlFor="native-temporary-expiry">结束时间（可选）</FieldLabel>
                  <Input
                    id="native-temporary-expiry"
                    type="datetime-local"
                    {...form.register("expires")}
                    disabled={loading || saving || !!command || !current}
                  />
                  <FieldError>{form.formState.errors.expires?.message}</FieldError>
                </Field>
                {lease && (
                  <p>
                    恢复基线：{formatRatio(lease.original_ratio)}，
                    {lease.expires_at
                      ? `结束于 ${new Date(lease.expires_at).toLocaleString()}`
                      : "未设置结束时间"}
                  </p>
                )}
                {props.legacy && !props.legacy.native_lease_id && (
                  <p>
                    旧记录尚未授权自动恢复。确认保存会重新授权；当前倍率仍与旧临时倍率相同时，沿用旧恢复基线{" "}
                    {formatRatio(props.legacy.original_ratio)}。
                  </p>
                )}
              </>
            )}
            {error && (
              <Alert variant="destructive">
                <AlertTitle>请确认操作结果</AlertTitle>
                <AlertDescription>{error}</AlertDescription>
              </Alert>
            )}
            {command && (
              <p className="text-muted-foreground text-xs">
                保留了本次命令。恢复只确认原结果；未提交的命令会被取消。
              </p>
            )}
            <SheetFooter className="px-0">
              <Button type="submit" disabled={loading || saving || !current}>
                {command ? "验证并恢复命令" : "验证并保存倍率"}
              </Button>
              {props.temporary && lease && (
                <Button
                  type="button"
                  variant="outline"
                  disabled={loading || saving || !!command || !current}
                  onClick={() => void form.handleSubmit((values) => send(values, true))()}
                >
                  验证并恢复原倍率
                </Button>
              )}
              <Button
                type="button"
                variant="outline"
                disabled={loading || saving}
                onClick={() => void read()}
              >
                重新读取
              </Button>
            </SheetFooter>
          </form>
        </SheetContent>
      </Sheet>
      {dialog}
    </>
  );
}

export function NativeGroupRatioButton(props: { onClick: () => void; temporary?: boolean }) {
  const auth = useAuth();
  if (auth.authProvider !== "newapi" || !auth.isSuperAdmin || !auth.can("downstream:manage"))
    return null;
  return (
    <Button type="button" variant="outline" size="sm" onClick={props.onClick}>
      {props.temporary ? "临时收费倍率" : "调整收费倍率"}
    </Button>
  );
}
