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
import { apiFetch, isApiError } from "@/lib/api";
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
type Recovery = { body: string; commandID: string; reason: string; registered: boolean; receiptNotFound?: boolean };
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
  const [readError, setReadError] = useState("");
  const [recovery, setRecovery] = useState<Recovery | null>(null);
  const [sending, setSending] = useState(false);
  const [result, setResult] = useState<Result | null>(null);
  const { confirm, dialog } = useConfirm();
  const form = useForm<z.infer<typeof schema>>({ resolver: zodResolver(schema), defaultValues: { reason: "" } });
  const { reset } = form;
  const saving = form.formState.isSubmitting || sending;
  const path = `/downstream/channels/${props.channel.id}/native-key-control`;
  const read = useCallback(async (signal?: AbortSignal) => {
    setLoading(true);
    setReadError("");
    try {
      const next = await apiFetch<View>(path, { signal });
      if (signal?.aborted) return;
      const body = next.pending ? next.pending_body : undefined;
      if (body) {
        const command = JSON.parse(body) as Partial<Command> | null;
        if (typeof command?.command_id !== "string" || !command.command_id || typeof command.reason !== "string") {
          throw new Error("待恢复命令格式无效，请重新读取候选");
        }
        const { command_id: commandID, reason } = command;
        setRecovery(previous => previous && previous.body !== body
          ? previous
          : { body, commandID, reason, registered: true });
      }
      // A completed command is absent from the pending view. Keep its exact
      // bytes available for receipt recovery if the submission response was lost.
      setView(next);
      setSelection("");
      reset({ reason: "" });
    } catch (err) {
      if (!signal?.aborted) {
        setView(null);
        setReadError(err instanceof SyntaxError ? "待恢复命令格式无效，请重新读取候选" : err instanceof Error ? err.message : "读取替换候选失败");
      }
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, [path, reset]);
  useEffect(() => {
    const controller = new AbortController();
    void read(controller.signal);
    return () => controller.abort();
  }, [read]);

  const send = async (command: Recovery, recover: boolean) => {
    setSending(true);
    setResult(null);
    setError("");
    try {
      const receipt = await apiFetch<Result>(recover ? "/downstream/native-key-recover" : "/downstream/native-key-control", { method: "POST", body: command.body });
      if (receipt?.command_id !== command.commandID || typeof receipt.committed !== "boolean" || typeof receipt.verified !== "boolean" || typeof receipt.cache_synced !== "boolean") {
        throw new Error("未收到可核对的原命令回执");
      }
      setResult(receipt);
      props.onUpdated();
      if (receipt.committed && receipt.verified && receipt.cache_synced) {
        toast.success("渠道 Key 已替换并验证");
        props.onClose();
      } else if (receipt.committed) {
        setRecovery({ ...command, registered: true });
        setError("替换已提交，当前配置或缓存尚未核对，请恢复结果后查看渠道");
      } else {
        setRecovery(null);
        setView(null);
        setSelection("");
        setError("原命令未执行，已安全取消。请重新读取候选后再提交新命令。");
      }
    } catch (err) {
      const code = isApiError(err) ? (err.body as { code?: string } | undefined)?.code : undefined;
      const message = err instanceof Error ? err.message : "结果尚未确认";
      if (!recover && isApiError(err, 409) && code === "RELAY_KEY_COMMAND_NOT_REGISTERED") {
        setView(null);
        setSelection("");
        setError("替换命令未登记。请重新读取候选后再提交。");
      } else if (!recover && isApiError(err) && [400, 401, 403, 413].includes(err.status)) {
        if (code === "SECURITY_PROOF_REQUIRED") {
          setError("安全验证未完成，替换命令未提交。");
        } else {
          setView(null);
          setSelection("");
          setError(message);
        }
      } else {
        const receiptNotFound = recover && isApiError(err, 409) && code === "RELAY_KEY_RECEIPT_NOT_FOUND";
        setRecovery({ ...command, receiptNotFound });
        setError(receiptNotFound ? "" : message);
        if (!recover) await read();
      }
    } finally {
      setSending(false);
    }
  };

  const submit = form.handleSubmit(async values => {
    if (loading || sending || recovery || view?.pending) return;
    const choice = view?.choices.find(item => item.command.command_id === selection);
    if (!choice) return;
    if (!(await confirm({ title: "确认替换渠道 Key", description: `渠道 #${props.channel.id} ${props.channel.name}${choice.slot_label ? ` 的 ${choice.slot_label}` : ""} 将使用 ${choice.account_name} · ${choice.key_name} · ${choice.group_name}（倍率 ${choice.ratio}）。${choice.command.binding_version ? "已有绑定将在渠道写入验证后同步更新。" : ""}${values.reason}`, confirmLabel: "安全验证并替换" }))) return;
    await send({ body: JSON.stringify({ ...choice.command, reason: values.reason }), commandID: choice.command.command_id, reason: values.reason, registered: false }, false);
  });

  const discardRecovery = async () => {
    setSending(true);
    try {
      if (!(await confirm({
        title: "放弃本地恢复记录？",
        description: "放弃后会重新读取该渠道的待处理命令和候选。此操作无法撤销仍在处理的替换命令。",
        confirmLabel: "放弃并重新读取",
      }))) return;
      setRecovery(null);
      setView(null);
      setSelection("");
      setResult(null);
      setError("");
      await read();
    } finally {
      setSending(false);
    }
  };

  const operationNotice = recovery?.receiptNotFound ? "服务端暂未找到原命令记录。命令仍可能在处理中，可重试恢复。" : error;
  const notice = [operationNotice, readError].filter(Boolean).join(" ") || view?.reason;

  return (
    <Sheet open onOpenChange={open => { if (!open && !saving) props.onClose(); }}>
      <SheetContent className="w-full sm:max-w-lg">
        <SheetHeader>
          <SheetTitle>替换渠道 Key · {props.channel.name}</SheetTitle>
          <SheetDescription>使用同一上游地址已有的有效 Key 记录，可选择多 Key 中的一项，其他 Key 和状态保持不变。已有单 Key 绑定会同步更新；未绑定渠道按现有规则判断归属。提交需要 NewAPI 安全验证。</SheetDescription>
        </SheetHeader>
        <form onSubmit={submit} className="space-y-4 px-4">
          {notice && <Alert><AlertTitle>{result?.committed ? "替换已提交" : "操作提示"}</AlertTitle><AlertDescription>{notice}</AlertDescription></Alert>}
          {loading && <p className="text-sm text-muted-foreground">正在读取当前渠道和候选…</p>}
          <FieldGroup>
            <Field>
              <FieldLabel>替换为</FieldLabel>
              <Select value={selection} onValueChange={setSelection} disabled={loading || saving || !!recovery || !view || view.pending}>
                <SelectTrigger aria-label="选择替换 Key"><SelectValue placeholder="选择同地址的 Key" /></SelectTrigger>
                <SelectContent><SelectGroup>{view?.choices.map(choice => <SelectItem key={choice.command.command_id} value={choice.command.command_id}>{choice.slot_label ? `${choice.slot_label} → ` : ""}{choice.account_name} · {choice.key_name} · {choice.group_name} · 倍率 {choice.ratio}</SelectItem>)}</SelectGroup></SelectContent>
              </Select>
            </Field>
            <Field data-invalid={!!form.formState.errors.reason}>
              <FieldLabel htmlFor="native-key-reason">替换原因</FieldLabel>
              {recovery
                ? <Textarea key="recovery" id="native-key-reason" value={recovery.reason} disabled />
                : <Textarea key="replacement" id="native-key-reason" {...form.register("reason")} disabled={saving || !!view?.pending} aria-invalid={!!form.formState.errors.reason} />}
              <FieldError errors={[form.formState.errors.reason]} />
            </Field>
          </FieldGroup>
          {recovery && <p className="text-xs text-muted-foreground">{!recovery.receiptNotFound && (recovery.registered ? "服务端已登记原命令。" : "原命令的登记状态尚未确认，请在关闭前核对结果。")}恢复会重新安全验证并核对回执，不会再次获取或写入 Key。</p>}
          <SheetFooter className="px-0">
            {recovery
              ? <Button type="button" disabled={loading || saving} onClick={() => void send(recovery, true)}>验证并恢复结果</Button>
              : <Button type="submit" disabled={loading || saving || !view || view.pending || !selection}>验证并替换 Key</Button>}
            {recovery?.receiptNotFound && <Button type="button" variant="outline" disabled={loading || saving} onClick={() => void discardRecovery()}>放弃本地恢复并重新读取</Button>}
            <Button type="button" variant="outline" disabled={loading || saving} onClick={() => { setError(""); setResult(null); void read(); }}>重新读取候选</Button>
            <Button type="button" variant="outline" disabled={loading || saving || !!recovery || !view || view.pending} onClick={() => openNativeChannelEditor(props.channel.id)}>在 NewAPI 编辑凭据</Button>
          </SheetFooter>
        </form>
        {dialog}
      </SheetContent>
    </Sheet>
  );
}
