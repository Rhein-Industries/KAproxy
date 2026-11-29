// Pieces several pages share: the live indicator with refresh, and confirmed admin actions.
import { signal, Text, View } from "nsh";
import { AlertDialog } from "nsh/base";
import { Dot, IconButton, toast } from "../ui";
import { connectionError, connectionPhase, lastUpdate, refresh } from "../store";

/** "Live" (or what went wrong) and a button that polls now. */
export function RefreshAction() {
  const busy = signal(false);
  const run = async () => {
    busy.set(true);
    await refresh();
    busy.set(false);
  };
  const stale = () => connectionPhase() === "stale";
  return (
    <View class="flex-row items-center gap-2">
      <View class="flex-row items-center gap-1.5">
        <Dot tone={stale() ? "bad" : "ok"} label={stale() ? "Not updating" : "Live"} />
        <Text class="text-xs text-muted-foreground truncate">
          {stale() ? (connectionError() ?? "Not updating") : lastUpdate() ? "Live · every 2 s" : "Connecting"}
        </Text>
      </View>
      <IconButton icon="refresh-cw" label="Refresh now" size="sm" disabled={busy()} onPress={() => void run()} />
    </View>
  );
}

/**
 * Asks before an action, runs it, and toasts what happened. Resolves true when it ran and succeeded.
 */
export async function confirmAndRun(opts: {
  title: string;
  message: string;
  confirm: string;
  destructive?: boolean;
  run: () => Promise<unknown>;
  done: string;
}): Promise<boolean> {
  const { action } = await AlertDialog.show({
    title: opts.title,
    description: opts.message,
    actions: [
      { id: "cancel", label: "Cancel", role: "cancel" },
      { id: "go", label: opts.confirm, role: opts.destructive ? "destructive" : "default" },
    ],
  });
  if (action !== "go") return false;
  try {
    await opts.run();
    toast(opts.done);
    await refresh();
    return true;
  } catch (e) {
    toast(e instanceof Error ? e.message : String(e), "bad");
    return false;
  }
}
