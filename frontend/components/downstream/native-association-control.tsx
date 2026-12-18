"use client";

import { zodResolver } from "@hookform/resolvers/zod";
import { useCallback, useEffect, useState } from "react";
import { useForm } from "react-hook-form";
import { toast } from "sonner";
import { z } from "zod";

import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { useConfirm } from "@/components/ui/confirm-dialog";
import {
  Field,
  FieldError,
  FieldGroup,
  FieldLabel,
} from "@/components/ui/field";
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { Textarea } from "@/components/ui/textarea";
import { apiFetch } from "@/lib/api";
import type { DownstreamRemoteChannel } from "@/lib/api-types";

type Command = {
  command_id: string;
  association_id: number;
  candidate_id: number;
  expected_version: string;
  operation: "confirm" | "clear";
  reason: string;
};
type View = {
  entries: {
    association: {
      id: number;
      active: boolean;
      manual?: boolean;
      upstream_channel_name?: string;
    };
    choices: {
      upstream_channel_name: string;
      key_name: string;
      group_name: string;
      ratio: number;
      command: Command;
    }[];
    clear?: Command;
  }[];
};
const schema = z.object({
  reason: z
    .string()
    .trim()
    .min(1, "请填写确认原因")
    .refine(
      (value) => new TextEncoder().encode(value).length <= 2000,
      "确认原因不能超过 2000 字节",
    ),
});

export function NativeAssociationControl(props: {
  channel: DownstreamRemoteChannel;
  onClose: () => void;
  onUpdated: () => void;
}) {
  const [view, setView] = useState<View | null>(null);
  const [selection, setSelection] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [pending, setPending] = useState<string | null>(null);
  const { confirm, dialog } = useConfirm();
  const form = useForm<z.infer<typeof schema>>({
    resolver: zodResolver(schema),
    defaultValues: { reason: "" },
  });
  const saving = form.formState.isSubmitting;
  const path = `/downstream/channels/${props.channel.id}/native-association`;
  const read = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true);
      setError("");
      try {
        const result = await apiFetch<View>(path, { signal });
        if (!signal?.aborted) {
          setView(result);
          setSelection("");
          setPending(null);
        }
      } catch (err) {
        if (!signal?.aborted) {
          setView(null);
          setError(err instanceof Error ? err.message : "读取归属候选失败");
        }
      } finally {
        if (!signal?.aborted) setLoading(false);
      }
    },
    [path],
  );
  useEffect(() => {
    const controller = new AbortController();
    void read(controller.signal);
    return () => controller.abort();
  }, [read]);
  const options =
    view?.entries.flatMap((entry) => [
      ...entry.choices.map((choice) => ({
        command: choice.command,
        label: `Key 记录 #${entry.association.id}${entry.association.active ? "" : "（已停用）"} → ${choice.upstream_channel_name} · ${choice.key_name} · ${choice.group_name} · 倍率 ${choice.ratio}`,
      })),
      ...(entry.clear
        ? [
            {
              command: entry.clear,
              label: `取消记录 #${entry.association.id} 的人工确认，恢复自动判断`,
            },
          ]
        : []),
    ]) ?? [];
  const submit = form.handleSubmit(async (values) => {
    const option = options.find(
      (item) => item.command.command_id === selection,
    );
    if (!pending && !option) return;
    const body =
      pending ?? JSON.stringify({ ...option!.command, reason: values.reason });
    if (
      !pending &&
      !(await confirm({
        title: "确认渠道归属",
        description: `${option!.label}。${values.reason}`,
        confirmLabel: "安全验证并确认",
      }))
    )
      return;
    setPending(body);
    setError("");
    try {
      const result = await apiFetch<{ replayed: boolean }>(path, {
        method: "POST",
        body,
      });
      props.onUpdated();
      toast.success(
        result.replayed
          ? "原命令已确认，请查看刷新后的当前归属"
          : "归属记录已保存",
      );
      props.onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : "确认结果尚未返回");
    }
  });
  return (
    <Sheet
      open
      onOpenChange={(open) => {
        if (!open && !saving) props.onClose();
      }}
    >
      <SheetContent className="w-full overflow-y-auto sm:max-w-lg">
        <SheetHeader>
          <SheetTitle>确认渠道归属</SheetTitle>
          <SheetDescription>
            {props.channel.name} · #{props.channel.id}
            。从当前匹配的缓存记录中确认上游归属；缓存过期或渠道变化后需要重新读取。已有旧绑定的渠道请先处理旧绑定。
          </SheetDescription>
        </SheetHeader>
        <form onSubmit={submit} className="flex flex-1 flex-col gap-4 px-4">
          {loading && <p role="status">正在读取候选…</p>}
          {!loading && view && options.length === 0 && (
            <Alert>
              <AlertTitle>暂无可确认候选</AlertTitle>
              <AlertDescription>
                需有未过期且匹配当前渠道密钥的上游记录。此页面不会触发上游登录或密钥获取。
              </AlertDescription>
            </Alert>
          )}
          <FieldGroup>
            <Field>
              <FieldLabel htmlFor="native-association-choice">
                归属候选
              </FieldLabel>
              <Select
                value={selection}
                onValueChange={setSelection}
                disabled={
                  loading || saving || !!pending || options.length === 0
                }
              >
                <SelectTrigger id="native-association-choice">
                  <SelectValue placeholder="请选择归属候选" />
                </SelectTrigger>
                <SelectContent>
                  <SelectGroup>
                    {options.map((item) => (
                      <SelectItem
                        key={item.command.command_id}
                        value={item.command.command_id}
                      >
                        {item.label}
                      </SelectItem>
                    ))}
                  </SelectGroup>
                </SelectContent>
              </Select>
            </Field>
            <Field data-invalid={!!form.formState.errors.reason}>
              <FieldLabel htmlFor="native-association-reason">
                确认原因
              </FieldLabel>
              <Textarea
                id="native-association-reason"
                {...form.register("reason")}
                disabled={loading || saving || !!pending}
                aria-invalid={!!form.formState.errors.reason}
              />
              <FieldError>{form.formState.errors.reason?.message}</FieldError>
            </Field>
          </FieldGroup>
          {error && (
            <Alert variant="destructive">
              <AlertTitle>请确认操作结果</AlertTitle>
              <AlertDescription>{error}</AlertDescription>
            </Alert>
          )}
          {pending && (
            <p className="text-muted-foreground text-xs">
              原命令已保留。重试使用相同内容并重新安全验证；回执不会恢复已经变化的旧归属。
            </p>
          )}
          <SheetFooter className="px-0">
            <Button
              type="submit"
              disabled={loading || saving || (!pending && !selection)}
            >
              {pending ? "重新验证并确认结果" : "验证并确认归属"}
            </Button>
            <Button
              type="button"
              variant="outline"
              disabled={saving || loading}
              onClick={() => void read()}
            >
              重新读取候选
            </Button>
          </SheetFooter>
        </form>
        {dialog}
      </SheetContent>
    </Sheet>
  );
}
