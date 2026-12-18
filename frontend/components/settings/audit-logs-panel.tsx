"use client";

import { useCallback, useEffect, useState } from "react";
import { toast } from "sonner";
import { ChevronLeft, ChevronRight, RefreshCw, ScrollText } from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { apiFetch } from "@/lib/api";
import { relativeTime } from "@/lib/format";
import { cn } from "@/lib/utils";

interface AuditLogItem {
  id: number;
  actor_user_id?: number | null;
  actor_username: string;
  action: string;
  target_type?: string;
  target_id?: string;
  result: string;
  ip?: string;
  user_agent?: string;
  created_at: string;
}

interface AuditPage {
  items: AuditLogItem[];
  total: number;
  page: number;
  page_size: number;
}

const resultTone: Record<string, string> = {
  success: "bg-emerald-50 text-emerald-700",
  failed: "bg-rose-50 text-rose-700",
  denied: "bg-amber-50 text-amber-700",
};

const PAGE_SIZE = 50;

export function AuditLogsPanel() {
  const [data, setData] = useState<AuditPage | null>(null);
  const [loading, setLoading] = useState(true);
  const [page, setPage] = useState(1);
  const [actionFilter, setActionFilter] = useState("");
  const [actorFilter, setActorFilter] = useState("");

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const params = new URLSearchParams({ page: String(page), page_size: String(PAGE_SIZE) });
      if (actionFilter.trim()) params.set("action", actionFilter.trim());
      if (actorFilter.trim()) params.set("actor", actorFilter.trim());
      const result = await apiFetch<AuditPage>(`/audit-logs?${params.toString()}`);
      setData(result);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "加载审计日志失败");
    } finally {
      setLoading(false);
    }
  }, [page, actionFilter, actorFilter]);

  useEffect(() => {
    void load();
  }, [load]);

  const totalPages = data ? Math.max(1, Math.ceil(data.total / data.page_size)) : 1;

  return (
    <Card className="overflow-hidden border-border shadow-none">
      <CardContent className="space-y-4 p-4 sm:p-6">
        <div className="flex flex-col gap-3 lg:flex-row lg:items-center lg:justify-between">
          <p className="max-w-2xl text-sm text-muted-foreground">
            登录、口令变更、用户/角色管理、step-up 等安全操作全部留痕；日志只追加不修改。
          </p>
          <div className="flex flex-wrap items-center gap-2">
            <Input
              value={actionFilter}
              onChange={(e) => {
                setActionFilter(e.target.value);
                setPage(1);
              }}
              placeholder="按动作过滤，如 login.failed"
              className="w-52"
            />
            <Input
              value={actorFilter}
              onChange={(e) => {
                setActorFilter(e.target.value);
                setPage(1);
              }}
              placeholder="按操作人过滤"
              className="w-40"
            />
            <Button size="sm" variant="outline" className="bg-background" onClick={() => void load()} disabled={loading}>
              <RefreshCw className={cn("size-3.5", loading && "animate-spin")} />
              刷新
            </Button>
          </div>
        </div>

        {loading && !data ? (
          <p className="text-sm text-muted-foreground">加载审计日志中...</p>
        ) : !data || data.items.length === 0 ? (
          <div className="rounded-2xl border border-dashed border-border bg-background/70 px-4 py-6">
            <p className="text-sm font-medium text-foreground">没有匹配的审计记录</p>
            <p className="mt-1 text-xs text-muted-foreground">调整过滤条件或清空后重试。</p>
          </div>
        ) : (
          <>
            <div className="overflow-x-auto rounded-2xl border border-border">
              <table className="w-full text-sm">
                <thead className="bg-muted/40 text-left text-xs text-muted-foreground">
                  <tr>
                    <th className="px-3 py-2 font-medium">时间</th>
                    <th className="px-3 py-2 font-medium">操作人</th>
                    <th className="px-3 py-2 font-medium">动作</th>
                    <th className="px-3 py-2 font-medium">对象</th>
                    <th className="px-3 py-2 font-medium">结果</th>
                    <th className="px-3 py-2 font-medium">来源 IP</th>
                  </tr>
                </thead>
                <tbody>
                  {data.items.map((item) => (
                    <tr key={item.id} className="border-t border-border/60 align-top">
                      <td className="whitespace-nowrap px-3 py-2 text-xs text-muted-foreground">
                        {relativeTime(item.created_at)}
                      </td>
                      <td className="whitespace-nowrap px-3 py-2">
                        <span className="font-medium">{item.actor_username}</span>
                      </td>
                      <td className="whitespace-nowrap px-3 py-2">
                        <code className="rounded bg-muted/60 px-1.5 py-0.5 text-xs">{item.action}</code>
                      </td>
                      <td className="whitespace-nowrap px-3 py-2 text-xs text-muted-foreground">
                        {item.target_type ? `${item.target_type}:${item.target_id}` : "—"}
                      </td>
                      <td className="whitespace-nowrap px-3 py-2">
                        <Badge
                          variant="outline"
                          className={cn(
                            "border-transparent",
                            resultTone[item.result] ?? "bg-slate-100 text-slate-600",
                          )}
                        >
                          {item.result}
                        </Badge>
                      </td>
                      <td className="whitespace-nowrap px-3 py-2 text-xs text-muted-foreground">
                        {item.ip || "—"}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <span>
                共 {data.total} 条 · 第 {data.page}/{totalPages} 页
              </span>
              <div className="flex items-center gap-1.5">
                <Button
                  size="sm"
                  variant="outline"
                  className="h-7 bg-background px-2"
                  onClick={() => setPage((p) => Math.max(1, p - 1))}
                  disabled={data.page <= 1 || loading}
                >
                  <ChevronLeft className="size-3.5" />
                  上一页
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  className="h-7 bg-background px-2"
                  onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
                  disabled={data.page >= totalPages || loading}
                >
                  下一页
                  <ChevronRight className="size-3.5" />
                </Button>
              </div>
            </div>
          </>
        )}
      </CardContent>
    </Card>
  );
}
