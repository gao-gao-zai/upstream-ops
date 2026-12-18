"use client";

import { zodResolver } from "@hookform/resolvers/zod";
import { useCallback, useEffect, useState } from "react";
import { useForm } from "react-hook-form";
import { toast } from "sonner";
import { z } from "zod";

import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { useConfirm } from "@/components/ui/confirm-dialog";
import { Field, FieldError, FieldGroup, FieldLabel } from "@/components/ui/field";
import { Select, SelectContent, SelectGroup, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Sheet, SheetContent, SheetDescription, SheetFooter, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { Textarea } from "@/components/ui/textarea";
import { apiFetch } from "@/lib/api";
import type { DownstreamRemoteChannel } from "@/lib/api-types";
import { openNativeChannelEditor } from "@/lib/native-auth";

type Command = {
  command_id: string;
  reason: string;
  [field: string]: unknown;
};
type View = {
  choices: { slot_label?: string; account_name: string; key_name: string; group_name: string; ratio: number; command: Command }[];
  pending: boolean;
  pending_body?: string;
  reason?: string;
};
type Result = { command_id: string; committed: boolean; verified: boolean; cache_synced: boolean };
const schema = z.object({
  reason: z.string().trim().min(1, "请填写替换原因").refine(value => new TextEncoder().encode(value).length <= 2000, "替换原因不能超过 2000 字节"),
});

export function NativeRelayKeyControl(props: {
  channel: DownstreamRemoteChannel;
  onClose: () => void;
  onUpdated: () => void;
}) {
  const [view, setView] = useState<View | null>(null);
  const [selection, setSelection] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [pending, setPending] = useState<string | null>(null);
  const [result, setResult] = useState<Result | null>(null);
  const { confirm, dialog } = useConfirm();
  const form = useForm<z.infer<typeof schema>>({ resolver: zodResolver(schema), defaultValues: { reason: "" } });
  const { reset } = form;
  const saving = form.formState.isSubmitting;
  const path = `/downstream/channels/${props.channel.id}/native-key-control`;
  const read = useCallback(async (signal?: AbortSignal) => {
    setLoading(true);
    setError("");
    try {
      const next = await apiFetch<View>(path, { signal });
      if (!signal?.aborted) {
        setView(next);
        setSelection("");
        setPending(next.pending_body ?? null);
        reset({ reason: next.pending_body ? (JSON.parse(next.pending_body) as Command).reason : "" });
      }
    } catch (err) {
      if (!signal?.aborted) setError(err instanceof Error ? err.message : "读取替换候选失败");
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, [path, reset]);
  useEffect(() => {
    const controller = new AbortController();
    void read(controller.signal);
    return () => controller.abort();
  }, [read]);

  const submit = form.handleSubmit(async values => {
    const choice = view?.choices.find(item => item.command.command_id === selection);
    if (!pending && !choice) return;
    const recovery = pending !== null;
    const body = pending ?? JSON.stringify({ ...choice!.command, reason: values.reason });
    if (!recovery && !(await confirm({ title: "确认替换渠道 Key", description: `渠道 #${props.channel.id} ${props.channel.name}${choice!.slot_label ? ` 的 ${choice!.slot_label}` : ""} 将使用 ${choice!.account_name} · ${choice!.key_name} · ${choice!.group_name}（倍率 ${choice!.ratio}）。${choice!.command.binding_version ? "已有绑定将在渠道写入验证后同步更新。" : ""}${values.reason}`, confirmLabel: "安全验证并替换" }))) return;
    setPending(body);
    setResult(null);
    setError("");
    try {
      const receipt = await apiFetch<Result>(recovery ? "/downstream/native-key-recover" : "/downstream/native-key-control", { method: "POST", body });
      setResult(receipt);
      props.onUpdated();
      if (receipt.committed && receipt.verified && receipt.cache_synced) {
        toast.success("渠道 Key 已替换并验证");
        props.onClose();
      } else {
        // Keep the original command available for a fresh readback. Recovery
        // does not reveal a supplier credential or replay the replacement.
        setError(receipt.committed ? "替换已提交，当前配置或缓存尚未核对，请恢复结果后查看渠道" : "原命令未执行，已安全取消；重新读取候选后才能提交新命令");
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "结果尚未确认，请恢复原命令");
    }
  });

  return (
    <Sheet open onOpenChange={open => { if (!open && !saving) props.onClose(); }}>
      <SheetContent className="w-full sm:max-w-lg">
        <SheetHeader>
          <SheetTitle>替换渠道 Key · {props.channel.name}</SheetTitle>
          <SheetDescription>使用同一上游地址已有的有效 Key 记录，可选择多 Key 中的一项，其他 Key 和状态保持不变。已有单 Key 绑定会同步更新；未绑定渠道按现有规则判断归属。提交需要 NewAPI 安全验证。</SheetDescription>
        </SheetHeader>
        <form onSubmit={submit} className="space-y-4 px-4">
          {(error || view?.reason) && <Alert><AlertTitle>{result?.committed ? "替换已提交" : "操作提示"}</AlertTitle><AlertDescription>{error || view?.reason}</AlertDescription></Alert>}
          {loading && <p className="text-sm text-muted-foreground">正在读取当前渠道和候选…</p>}
          <FieldGroup>
            <Field>
              <FieldLabel>替换为</FieldLabel>
              <Select value={selection} onValueChange={setSelection} disabled={loading || saving || !!pending || !!view?.pending}>
                <SelectTrigger aria-label="选择替换 Key"><SelectValue placeholder="选择同地址的 Key" /></SelectTrigger>
                <SelectContent><SelectGroup>{view?.choices.map(choice => <SelectItem key={choice.command.command_id} value={choice.command.command_id}>{choice.slot_label ? `${choice.slot_label} → ` : ""}{choice.account_name} · {choice.key_name} · {choice.group_name} · 倍率 {choice.ratio}</SelectItem>)}</SelectGroup></SelectContent>
              </Select>
            </Field>
            <Field data-invalid={!!form.formState.errors.reason}>
              <FieldLabel htmlFor="native-key-reason">替换原因</FieldLabel>
              <Textarea id="native-key-reason" {...form.register("reason")} disabled={saving || !!pending} aria-invalid={!!form.formState.errors.reason} />
              <FieldError errors={[form.formState.errors.reason]} />
            </Field>
          </FieldGroup>
          {pending && <p className="text-xs text-muted-foreground">原命令已保留。恢复会重新安全验证并核对回执，不会再次获取或写入 Key。</p>}
          <SheetFooter className="px-0">
            <Button type="submit" disabled={loading || saving || (!pending && (!selection || !!view?.pending))}>{pending ? "验证并恢复结果" : "验证并替换 Key"}</Button>
            <Button type="button" variant="outline" disabled={loading || saving} onClick={() => void read()}>重新读取候选</Button>
            <Button type="button" variant="outline" disabled={saving || !!pending || !!view?.pending} onClick={() => openNativeChannelEditor(props.channel.id)}>在 NewAPI 编辑凭据</Button>
          </SheetFooter>
        </form>
        {dialog}
      </SheetContent>
    </Sheet>
  );
}
