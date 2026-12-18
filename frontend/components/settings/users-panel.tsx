"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { toast } from "sonner";
import {
  KeyRound,
  Plus,
  RefreshCw,
  Search,
  ShieldCheck,
  Trash2,
  UserCog,
  UsersRound,
} from "lucide-react";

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
import { Switch } from "@/components/ui/switch";
import { useConfirm } from "@/components/ui/confirm-dialog";
import { useAuth } from "@/lib/auth-context";
import { apiFetch, StepUpRequiredError } from "@/lib/api";
import { relativeTime } from "@/lib/format";
import { cn } from "@/lib/utils";

export interface UserView {
  id: number;
  username: string;
  display_name: string;
  email?: string;
  status: "active" | "disabled";
  is_super_admin: boolean;
  all_channels: boolean;
  must_change_password: boolean;
  extra_permissions: string[];
  roles: { id: number; code: string; name: string; is_builtin: boolean }[];
  permissions_version: number;
  last_login_at?: string | null;
  last_login_ip?: string;
  locked_until?: string | null;
  created_at: string;
}

export interface RoleDetail {
  id: number;
  code: string;
  name: string;
  description: string;
  permissions: string[];
  is_builtin: boolean;
  user_count: number;
}

export function UsersPanel() {
  const { can, isSuperAdmin, refreshMe } = useAuth();
  const { confirm, dialog: confirmDialog } = useConfirm();
  const [users, setUsers] = useState<UserView[] | null>(null);
  const [roles, setRoles] = useState<RoleDetail[]>([]);
  const [loading, setLoading] = useState(true);
  const [search, setSearch] = useState("");
  const [editing, setEditing] = useState<UserView | null>(null);
  const [creating, setCreating] = useState(false);

  const canManage = can("users:manage");

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const [userList, roleList] = await Promise.all([
        apiFetch<UserView[]>("/users"),
        apiFetch<RoleDetail[]>("/roles"),
      ]);
      setUsers(userList);
      setRoles(roleList);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "加载用户失败");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const filtered = useMemo(() => {
    const list = users ?? [];
    const q = search.trim().toLowerCase();
    if (!q) return list;
    return list.filter(
      (u) =>
        u.username.toLowerCase().includes(q) ||
        u.display_name.toLowerCase().includes(q) ||
        (u.email ?? "").toLowerCase().includes(q),
    );
  }, [users, search]);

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

  async function handleDelete(user: UserView) {
    const ok = await confirm({
      title: `删除用户 ${user.username}？`,
      description: "删除后该用户的所有会话与角色关联立即失效，不可恢复。",
      confirmLabel: "删除",
      destructive: true,
    });
    if (!ok) return;
    await guarded(`删除用户 ${user.username}`, async () => {
      await apiFetch(`/users/${user.id}`, { method: "DELETE" });
      toast.success(`已删除 ${user.username}`);
      await load();
    });
  }

  async function handleToggleStatus(user: UserView) {
    const next = user.status === "active" ? "disabled" : "active";
    await guarded(`${next === "disabled" ? "停用" : "启用"}用户 ${user.username}`, async () => {
      await apiFetch(`/users/${user.id}/status`, {
        method: "POST",
        body: JSON.stringify({ status: next }),
      });
      toast.success(next === "disabled" ? `已停用 ${user.username}` : `已启用 ${user.username}`);
      await load();
    });
  }

  async function handleResetPassword(user: UserView) {
    await guarded(`重置 ${user.username} 的口令`, async () => {
      const res = await apiFetch<{ password: string }>(`/users/${user.id}/reset-password`, {
        method: "POST",
      });
      await confirm({
        title: `${user.username} 的新口令`,
        description: `${res.password}\n请立即复制并交给用户；此口令仅显示一次，且用户首次登录后必须修改。`,
        confirmLabel: "我已保存",
      });
      await load();
    });
  }

  async function handleRevokeSessions(user: UserView) {
    await guarded(`强制 ${user.username} 下线`, async () => {
      await apiFetch(`/users/${user.id}/revoke-sessions`, { method: "POST" });
      toast.success(`${user.username} 的所有会话已失效`);
    });
  }

  return (
    <Card className="overflow-hidden border-border shadow-none">
      <CardContent className="space-y-4 p-4 sm:p-6">
        <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <div className="relative max-w-sm flex-1">
            <Search className="absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="搜索用户名 / 显示名 / 邮箱"
              className="pl-8"
            />
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="outline" className="bg-background" onClick={() => void load()} disabled={loading}>
              <RefreshCw className={cn("size-3.5", loading && "animate-spin")} />
              刷新
            </Button>
            {canManage ? (
              <Button size="sm" onClick={() => setCreating(true)}>
                <Plus className="size-3.5" />
                新建用户
              </Button>
            ) : null}
          </div>
        </div>

        {loading && !users ? (
          <p className="text-sm text-muted-foreground">加载用户中...</p>
        ) : filtered.length === 0 ? (
          <div className="rounded-2xl border border-dashed border-border bg-background/70 px-4 py-6">
            <p className="text-sm font-medium text-foreground">
              {search ? "没有匹配的用户" : "还没有用户"}
            </p>
            <p className="mt-1 text-xs text-muted-foreground">
              {search ? "换个关键词试试。" : "点击右上角新建用户，为成员分配角色与权限。"}
            </p>
          </div>
        ) : (
          <div className="space-y-3">
            {filtered.map((user) => (
              <div key={user.id} className="rounded-2xl border border-border bg-background/80 p-4">
                <div className="flex flex-col gap-3 lg:flex-row lg:items-start lg:justify-between">
                  <div className="flex min-w-0 items-start gap-3">
                    <div className="mt-0.5 flex size-9 shrink-0 items-center justify-center rounded-xl border border-border bg-muted/40">
                      {user.is_super_admin ? (
                        <ShieldCheck className="size-4 text-violet-600" />
                      ) : (
                        <UsersRound className="size-4 text-muted-foreground" />
                      )}
                    </div>
                    <div className="min-w-0 space-y-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="truncate text-sm font-semibold text-foreground">
                          {user.display_name || user.username}
                        </p>
                        <span className="text-xs text-muted-foreground">@{user.username}</span>
                        {user.is_super_admin ? (
                          <Badge variant="outline" className="border-transparent bg-violet-50 text-violet-700">
                            超级管理员
                          </Badge>
                        ) : null}
                        <Badge
                          variant="outline"
                          className={cn(
                            "border-transparent",
                            user.status === "active"
                              ? "bg-emerald-50 text-emerald-700"
                              : "bg-slate-100 text-slate-500",
                          )}
                        >
                          {user.status === "active" ? "启用中" : "已停用"}
                        </Badge>
                        {user.must_change_password ? (
                          <Badge variant="outline" className="border-transparent bg-amber-50 text-amber-700">
                            待改密
                          </Badge>
                        ) : null}
                        {user.locked_until && new Date(user.locked_until) > new Date() ? (
                          <Badge variant="outline" className="border-transparent bg-rose-50 text-rose-700">
                            锁定中
                          </Badge>
                        ) : null}
                      </div>
                      <div className="flex flex-wrap gap-1.5">
                        {user.roles.length === 0 ? (
                          <span className="text-xs text-muted-foreground">未分配角色</span>
                        ) : (
                          user.roles.map((role) => (
                            <Badge key={role.id} variant="outline" className="border-border bg-muted/40">
                              {role.name}
                              {role.is_builtin ? " ·内置" : ""}
                            </Badge>
                          ))
                        )}
                      </div>
                      <p className="text-xs text-muted-foreground">
                        最近登录 {user.last_login_at ? relativeTime(user.last_login_at) : "从未"}
                        {user.last_login_ip ? ` · ${user.last_login_ip}` : ""}
                      </p>
                    </div>
                  </div>
                  {canManage ? (
                    <div className="flex shrink-0 flex-wrap items-center gap-2">
                      <Button size="sm" variant="outline" className="bg-background" onClick={() => setEditing(user)}>
                        <UserCog className="size-3.5" />
                        编辑
                      </Button>
                      <Button size="sm" variant="outline" className="bg-background" onClick={() => void handleResetPassword(user)}>
                        <KeyRound className="size-3.5" />
                        重置口令
                      </Button>
                      <Button size="sm" variant="outline" className="bg-background" onClick={() => void handleRevokeSessions(user)}>
                        下线
                      </Button>
                      <Button size="sm" variant="outline" className="bg-background" onClick={() => void handleToggleStatus(user)}>
                        {user.status === "active" ? "停用" : "启用"}
                      </Button>
                      <Button size="sm" variant="outline" className="bg-background text-destructive hover:text-destructive" onClick={() => void handleDelete(user)}>
                        <Trash2 className="size-3.5" />
                        删除
                      </Button>
                    </div>
                  ) : null}
                </div>
              </div>
            ))}
          </div>
        )}
      </CardContent>

      <UserFormDialog
        open={creating || editing !== null}
        user={editing}
        roles={roles}
        isSuperAdmin={isSuperAdmin}
        onClose={() => {
          setCreating(false);
          setEditing(null);
        }}
        onSaved={async () => {
          setCreating(false);
          setEditing(null);
          await load();
          await refreshMe().catch(() => {});
        }}
        guarded={guarded}
      />

      {confirmDialog}
    </Card>
  );
}

function UserFormDialog({
  open,
  user,
  roles,
  isSuperAdmin,
  onClose,
  onSaved,
  guarded,
}: {
  open: boolean;
  user: UserView | null;
  roles: RoleDetail[];
  isSuperAdmin: boolean;
  onClose: () => void;
  onSaved: () => Promise<void>;
  guarded: (label: string, action: () => Promise<void>) => Promise<void>;
}) {
  const isCreate = user === null;
  const [username, setUsername] = useState("");
  const [displayName, setDisplayName] = useState("");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [roleIDs, setRoleIDs] = useState<number[]>([]);
  const [superAdmin, setSuperAdmin] = useState(false);
  const [mustChange, setMustChange] = useState(true);
  const [allChannels, setAllChannels] = useState(true);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!open) return;
    if (user) {
      setUsername(user.username);
      setDisplayName(user.display_name);
      setEmail(user.email ?? "");
      setRoleIDs(user.roles.map((r) => r.id));
      setSuperAdmin(user.is_super_admin);
      setAllChannels(user.all_channels);
      setMustChange(user.must_change_password);
      setPassword("");
    } else {
      setUsername("");
      setDisplayName("");
      setEmail("");
      setPassword("");
      setRoleIDs([]);
      setSuperAdmin(false);
      setMustChange(true);
      setAllChannels(true);
    }
  }, [open, user]);

  function toggleRole(id: number) {
    setRoleIDs((prev) => (prev.includes(id) ? prev.filter((v) => v !== id) : [...prev, id]));
  }

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    if (busy) return;
    setBusy(true);
    try {
      if (isCreate) {
        await guarded("创建用户", async () => {
          await apiFetch("/users", {
            method: "POST",
            body: JSON.stringify({
              username,
              display_name: displayName,
              email,
              password,
              role_ids: roleIDs,
              is_super_admin: superAdmin,
              must_change_password: mustChange,
              all_channels: allChannels,
            }),
          });
          toast.success(`已创建 ${username}`);
        });
      } else {
        await guarded("更新用户", async () => {
          await apiFetch(`/users/${user.id}`, {
            method: "PUT",
            body: JSON.stringify({
              display_name: displayName,
              email,
              role_ids: roleIDs,
              all_channels: allChannels,
            }),
          });
          toast.success(`已更新 ${user.username}`);
        });
      }
      await onSaved();
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog open={open} onOpenChange={(next) => !next && onClose()}>
      <DialogContent className="flex max-h-[85vh] flex-col gap-4 overflow-hidden sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>{isCreate ? "新建用户" : `编辑 ${user?.username}`}</DialogTitle>
          <DialogDescription>
            {isCreate
              ? "为成员创建账号并分配角色；首次口令建议勾选“登录后必须修改”。"
              : "调整显示资料与角色分配；权限立即生效，无需该用户重新登录。"}
          </DialogDescription>
        </DialogHeader>
        {/* 弹窗内容区：唯一滚动层，避免与角色列表的内部滚动嵌套导致控件被截断 */}
        <form
          onSubmit={handleSubmit}
          className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto pr-1"
        >
          <div className="grid gap-4 sm:grid-cols-2">
            {isCreate ? (
              <div className="space-y-2">
                <Label htmlFor="user-username">用户名</Label>
                <Input
                  id="user-username"
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  required
                  minLength={3}
                  maxLength={64}
                  placeholder="字母/数字/._-，3-64 位"
                />
              </div>
            ) : null}
            {isCreate ? (
              <div className="space-y-2">
                <Label htmlFor="user-password">初始口令</Label>
                <Input
                  id="user-password"
                  type="password"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  required
                  minLength={12}
                  placeholder="至少 12 位，不能与用户名相同"
                />
              </div>
            ) : null}
            <div className="space-y-2">
              <Label htmlFor="user-display">显示名</Label>
              <Input
                id="user-display"
                value={displayName}
                onChange={(e) => setDisplayName(e.target.value)}
                placeholder="可选"
              />
            </div>
            <div className="space-y-2">
              <Label htmlFor="user-email">邮箱</Label>
              <Input
                id="user-email"
                type="email"
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                placeholder="可选"
              />
            </div>
          </div>

          <div className="space-y-2">
            <Label>角色（可多选）</Label>
            {roles.length === 0 ? (
              <p className="text-xs text-muted-foreground">暂无角色可选。</p>
            ) : (
              <div className="grid gap-2 rounded-lg border border-border p-2">
                {roles.map((role) => (
                  <label
                    key={role.id}
                    className="flex cursor-pointer items-center gap-2 rounded px-1 py-0.5 text-sm hover:bg-muted/50"
                  >
                    <input
                      type="checkbox"
                      checked={roleIDs.includes(role.id)}
                      onChange={() => toggleRole(role.id)}
                      className="accent-foreground"
                    />
                    <span className="font-medium">{role.name}</span>
                    {role.is_builtin ? (
                      <Badge variant="outline" className="border-transparent bg-muted text-muted-foreground">
                        内置
                      </Badge>
                    ) : null}
                    <span className="truncate text-xs text-muted-foreground">{role.description}</span>
                  </label>
                ))}
              </div>
            )}
          </div>

          <div className="space-y-3 rounded-lg border border-border p-3">
            {isSuperAdmin ? (
              <label className="flex items-center justify-between gap-3 text-sm">
                <span>
                  超级管理员
                  <span className="ml-1 text-xs text-muted-foreground">跳过一切权限判定</span>
                </span>
                <Switch checked={superAdmin} onCheckedChange={setSuperAdmin} disabled={!isCreate && user?.is_super_admin} />
              </label>
            ) : null}
            {isCreate ? (
              <label className="flex items-center justify-between gap-3 text-sm">
                <span>
                  登录后必须修改口令
                  <span className="ml-1 text-xs text-muted-foreground">推荐</span>
                </span>
                <Switch checked={mustChange} onCheckedChange={setMustChange} />
              </label>
            ) : null}
            <label className="flex items-center justify-between gap-3 text-sm">
              <span>
                可见全部渠道
                <span className="ml-1 text-xs text-muted-foreground">关闭则按渠道白名单（当前版本默认全开）</span>
              </span>
              <Switch checked={allChannels} onCheckedChange={setAllChannels} />
            </label>
          </div>

          {/* 底部按钮固定在滚动区外，防止被长表单顶出视口 */}
          <DialogFooter className="sticky bottom-0 -mx-1 border-t border-border bg-background pt-3">
            <Button type="button" variant="outline" onClick={onClose} disabled={busy}>
              取消
            </Button>
            <Button type="submit" disabled={busy}>
              {busy ? "保存中..." : isCreate ? "创建" : "保存"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
