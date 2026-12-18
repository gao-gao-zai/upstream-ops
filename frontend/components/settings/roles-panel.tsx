"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { toast } from "sonner";
import { Copy, Plus, RefreshCw, ShieldCheck, Tags, Trash2 } from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useAuth } from "@/lib/auth-context";
import { apiFetch, StepUpRequiredError } from "@/lib/api";
import { cn } from "@/lib/utils";

import type { RoleDetail } from "@/components/settings/users-panel";

export interface PermissionGroupView {
  /** 组标识，如 "dashboard"。 */
  key: string
  /** 组显示名，如"仪表盘"。 */
  name: string
  permissions: {
    /** 权限点，如 "dashboard:read"（与后端 PermissionDefinition 的 json:"perm" 对齐）。 */
    perm: string
    name: string
    description?: string
    high_risk?: boolean
  }[]
}

export interface CatalogView {
  groups: PermissionGroupView[]
  implications: Record<string, string[]>
  builtin_roles: {
    code: string
    name: string
    description: string
    permissions: string[]
  }[]
  total: number
}

export function RolesPanel() {
  const { can } = useAuth();
  const [roles, setRoles] = useState<RoleDetail[] | null>(null);
  const [catalog, setCatalog] = useState<CatalogView | null>(null);
  const [loading, setLoading] = useState(true);
  const [editing, setEditing] = useState<RoleDetail | null>(null);
  const [creating, setCreating] = useState(false);

  const canManage = can("roles:manage");

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [roleList, catalogView] = await Promise.all([
        apiFetch<RoleDetail[]>("/roles"),
        apiFetch<CatalogView>("/permissions"),
      ]);
      setRoles(roleList);
      setCatalog(catalogView);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "加载角色失败");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  /** 高危操作执行器：step-up 由全局对话框处理（apiFetch 自动弹框并重放），
   *  这里只负责错误提示；StepUpRequiredError 逸出仅发生在用户取消验证时。 */
  const guarded = useCallback(async (label: string, action: () => Promise<void>) => {
    try {
      await action();
    } catch (err) {
      if (err instanceof StepUpRequiredError) {
        toast.error(`已取消验证，未执行：${label}`);
        return;
      }
      toast.error(err instanceof Error ? err.message : "操作失败");
    }
  }, []);

  async function handleDelete(role: RoleDetail) {
    const ok = window.confirm(`删除角色 ${role.name}？删除前请先解除所有用户的关联。`);
    if (!ok) return;
    await guarded(`删除角色 ${role.name}`, async () => {
      await apiFetch(`/roles/${role.id}`, { method: "DELETE" });
      toast.success(`已删除 ${role.name}`);
      await load();
    });
  }

  function startCopyBuiltin(builtin: CatalogView["builtin_roles"][number]) {
    setEditing({
      id: 0,
      code: `${builtin.code}_copy`,
      name: `${builtin.name}（副本）`,
      description: builtin.description,
      permissions: [...builtin.permissions],
      is_builtin: false,
      user_count: 0,
    });
  }

  return (
    <Card className="overflow-hidden border-border shadow-none">
      <CardContent className="space-y-4 p-4 sm:p-6">
        <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <p className="text-sm text-muted-foreground">
            角色是命名的权限集合；内置角色不可修改权限（可改显示文案），需要微调时复制为自定义角色。
            共 {catalog?.total ?? "—"} 个权限点。
          </p>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="outline" className="bg-background" onClick={() => void load()} disabled={loading}>
              <RefreshCw className={cn("size-3.5", loading && "animate-spin")} />
              刷新
            </Button>
            {canManage ? (
              <Button size="sm" onClick={() => setCreating(true)}>
                <Plus className="size-3.5" />
                新建角色
              </Button>
            ) : null}
          </div>
        </div>

        {loading && !roles ? (
          <p className="text-sm text-muted-foreground">加载角色中...</p>
        ) : (
          <div className="space-y-3">
            {(roles ?? []).map((role) => (
              <div key={role.id} className="rounded-2xl border border-border bg-background/80 p-4">
                <div className="flex flex-col gap-3 lg:flex-row lg:items-start lg:justify-between">
                  <div className="min-w-0 space-y-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <p className="text-sm font-semibold text-foreground">{role.name}</p>
                      <code className="rounded bg-muted/60 px-1.5 py-0.5 text-xs text-muted-foreground">{role.code}</code>
                      {role.is_builtin ? (
                        <Badge variant="outline" className="border-transparent bg-violet-50 text-violet-700">
                          内置
                        </Badge>
                      ) : null}
                      <Badge variant="outline" className="border-border bg-muted/40">
                        {role.user_count} 个用户
                      </Badge>
                      <Badge variant="outline" className="border-border bg-muted/40">
                        {role.permissions.length} 项权限
                      </Badge>
                    </div>
                    <p className="text-xs leading-5 text-muted-foreground">{role.description || "—"}</p>
                  </div>
                  {canManage ? (
                    <div className="flex shrink-0 flex-wrap items-center gap-2">
                      {!role.is_builtin ? (
                        <Button size="sm" variant="outline" className="bg-background" onClick={() => setEditing(role)}>
                          <Tags className="size-3.5" />
                          编辑权限
                        </Button>
                      ) : null}
                      {!role.is_builtin ? (
                        <Button
                          size="sm"
                          variant="outline"
                          className="bg-background text-destructive hover:text-destructive"
                          onClick={() => void handleDelete(role)}
                        >
                          <Trash2 className="size-3.5" />
                          删除
                        </Button>
                      ) : null}
                    </div>
                  ) : null}
                </div>
              </div>
            ))}
          </div>
        )}

        {catalog ? (
          <div className="space-y-2 rounded-2xl border border-dashed border-border bg-background/70 p-4">
            <p className="text-sm font-medium text-foreground">从内置模板复制</p>
            <div className="flex flex-wrap gap-2">
              {catalog.builtin_roles.map((builtin) => (
                <Button
                  key={builtin.code}
                  size="sm"
                  variant="outline"
                  className="bg-background"
                  onClick={() => startCopyBuiltin(builtin)}
                  disabled={!canManage}
                  title={builtin.description}
                >
                  <Copy className="size-3.5" />
                  {builtin.name}
                </Button>
              ))}
            </div>
          </div>
        ) : null}
      </CardContent>

      <RoleFormDialog
        open={creating || editing !== null}
        role={editing}
        catalog={catalog}
        onClose={() => {
          setCreating(false);
          setEditing(null);
        }}
        onSaved={async () => {
          setCreating(false);
          setEditing(null);
          await load();
        }}
        guarded={guarded}
      />
    </Card>
  );
}

function RoleFormDialog({
  open,
  role,
  catalog,
  onClose,
  onSaved,
  guarded,
}: {
  open: boolean;
  role: RoleDetail | null;
  catalog: CatalogView | null;
  onClose: () => void;
  onSaved: () => Promise<void>;
  guarded: (label: string, action: () => Promise<void>) => Promise<void>;
}) {
  const isCreate = role === null || role.id === 0;
  const [code, setCode] = useState("");
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [perms, setPerms] = useState<Set<string>>(new Set());
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!open) return;
    if (role) {
      setCode(role.code);
      setName(role.name);
      setDescription(role.description);
      setPerms(new Set(role.permissions));
    } else {
      setCode("");
      setName("");
      setDescription("");
      setPerms(new Set());
    }
  }, [open, role]);

  const implied = useMemo(() => {
    // 计算当前勾选集的蕴含闭包，用于展示"自动包含"。
    const result = new Set<string>();
    const queue = [...perms];
    while (queue.length > 0) {
      const cur = queue.pop() as string;
      if (result.has(cur)) continue;
      result.add(cur);
      for (const next of catalog?.implications[cur] ?? []) {
        if (!result.has(next)) queue.push(next);
      }
    }
    return result;
  }, [perms, catalog]);

  function togglePerm(key: string) {
    setPerms((prev) => {
      const next = new Set(prev);
      if (next.has(key)) {
        // 直接勾选的项：正常取消（它蕴含出的权限会随之消失）。
        next.delete(key);
        return next;
      }
      if (implied.has(key)) {
        // 显示为勾选但来自蕴含（比如勾了 manage 自动带出的 read）：
        // 取消它 = 移除所有蕴含出它的直接勾选项，保持视觉与操作一致，
        // 避免出现"点一个复选框整组跳变"的错乱。
        for (const source of [...next]) {
          if (source !== key && impliesClosure(catalog, source).has(key)) {
            next.delete(source);
          }
        }
        return next;
      }
      // 未勾选：正常加入。
      next.add(key);
      return next;
    });
  }

  /** 计算单个权限的蕴含闭包（含自身）。 */
  function impliesClosure(cat: CatalogView | null, key: string): Set<string> {
    const result = new Set<string>();
    const queue = [key];
    while (queue.length > 0) {
      const cur = queue.pop() as string;
      if (result.has(cur)) continue;
      result.add(cur);
      for (const next of cat?.implications[cur] ?? []) {
        if (!result.has(next)) queue.push(next);
      }
    }
    return result;
  }

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    if (busy) return;
    setBusy(true);
    try {
      const payload = {
        code,
        name,
        description,
        permissions: [...perms],
      };
      if (isCreate) {
        await guarded("创建角色", async () => {
          await apiFetch("/roles", { method: "POST", body: JSON.stringify(payload) });
          toast.success(`已创建角色 ${name}`);
        });
      } else {
        await guarded("更新角色", async () => {
          await apiFetch(`/roles/${role.id}`, { method: "PUT", body: JSON.stringify(payload) });
          toast.success(`已更新角色 ${name}；持有者的权限已即时生效`);
        });
      }
      await onSaved();
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog open={open} onOpenChange={(next) => !next && onClose()}>
      <DialogContent className="flex max-h-[85vh] flex-col gap-4 overflow-hidden sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{isCreate ? "新建角色" : `编辑角色 ${role?.name}`}</DialogTitle>
          <DialogDescription>
            勾选权限点后保存。勾选管理类权限会自动包含对应的读取权限（界面会标出）。
          </DialogDescription>
        </DialogHeader>
        {/* 权限矩阵较长：form 作为唯一滚动层，底部按钮固定 */}
        <form
          onSubmit={handleSubmit}
          className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto pr-1"
        >
          <div className="grid gap-4 sm:grid-cols-3">
            <div className="space-y-2">
              <Label htmlFor="role-code">角色代码</Label>
              <Input
                id="role-code"
                value={code}
                onChange={(e) => setCode(e.target.value)}
                required
                maxLength={64}
                placeholder="如 night_operator"
                disabled={!isCreate}
              />
            </div>
            <div className="space-y-2">
              <Label htmlFor="role-name">名称</Label>
              <Input id="role-name" value={name} onChange={(e) => setName(e.target.value)} required maxLength={128} />
            </div>
            <div className="space-y-2">
              <Label htmlFor="role-desc">描述</Label>
              <Input id="role-desc" value={description} onChange={(e) => setDescription(e.target.value)} maxLength={512} />
            </div>
          </div>

          <div className="space-y-3">
            {(catalog?.groups ?? []).map((group) => (
              <div key={group.key} className="rounded-lg border border-border p-3">
                <p className="text-sm font-medium text-foreground">{group.name}</p>
                <div className="grid gap-1.5 sm:grid-cols-2">
                  {group.permissions.map((perm) => {
                    const checked = implied.has(perm.perm);
                    const direct = perms.has(perm.perm);
                    return (
                      <label
                        key={perm.perm}
                        className={cn(
                          "flex cursor-pointer items-start gap-2 rounded px-1.5 py-1 text-sm hover:bg-muted/50",
                          !direct && checked && "opacity-70",
                        )}
                        title={direct ? undefined : "由已勾选的管理权限自动包含"}
                      >
                        <input
                          type="checkbox"
                          checked={checked}
                          onChange={() => togglePerm(perm.perm)}
                          className="mt-0.5 accent-foreground"
                        />
                        <span className="min-w-0">
                          <span className="font-medium">{perm.name}</span>
                          {perm.high_risk ? (
                            <Badge variant="outline" className="ml-1.5 border-transparent bg-rose-50 text-rose-700">
                              高危
                            </Badge>
                          ) : null}
                          {!direct && checked ? (
                            <Badge variant="outline" className="ml-1.5 border-transparent bg-muted text-muted-foreground">
                              自动包含
                            </Badge>
                          ) : null}
                          <span className="block truncate text-xs text-muted-foreground" title={perm.description}>
                            {perm.description || perm.perm}
                          </span>
                        </span>
                      </label>
                    );
                  })}
                </div>
              </div>
            ))}
          </div>

          <DialogFooter className="sticky bottom-0 -mx-1 border-t border-border bg-background pt-3">
            <Button type="button" variant="outline" onClick={onClose} disabled={busy}>
              取消
            </Button>
            <Button type="submit" disabled={busy}>
              {busy ? "保存中..." : "保存"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
