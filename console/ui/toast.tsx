// Toasts: `toast()` from anywhere, `Toaster` once at the root.
import { Overlay, signal, Text, View } from "nsh";
import { Toast, type ToastEntry, ToastManager, ToastStack } from "nsh/base";
import { Icon } from "./icon";

type Message = { title: string; tone: "ok" | "bad" | "info" };

const manager = new ToastManager();
const shown = signal<ToastEntry[]>([]);
const expanded = signal(false);
const sync = () => shown.set(manager.visible(3));
let ticking: ReturnType<typeof setInterval> | null = null;

function tick() {
  if (manager.advance(expanded()).changed) sync();
  if (shown().length === 0 && ticking) {
    clearInterval(ticking);
    ticking = null;
  }
}

export function toast(title: string, tone: Message["tone"] = "ok") {
  manager.push(crypto.randomUUID(), { title, tone } satisfies Message, { timeout: tone === "bad" ? 8000 : 4000 });
  sync();
  if (!ticking) ticking = setInterval(tick, 50);
}

export function Toaster() {
  return (
    <If when={shown().length > 0}>
    <Overlay class="bottom-0 right-0 p-4">
      <ToastStack
        placement="bottomRight"
        class="w-80"
        onExpandedChange={(e) => expanded.set(e.expanded)}
        onCancel={() => {
          const newest = shown().filter((t) => t.status !== "ending").at(-1);
          if (newest) {
            manager.dismiss(newest.id);
            sync();
          }
        }}
      >
        <Each of={shown()} key={(t: ToastEntry) => t.id}>
          {(t) => {
            const m = () => t().value as Message;
            return (
              <Toast
                transitionStatus={t().status}
                accessibilityLabel={m().title}
                onDismissRequest={() => {
                  manager.dismiss(t().id);
                  sync();
                }}
                class="flex-row items-center gap-2 rounded-(--radius-lg) border border-border bg-popover px-3 py-2.5 shadow-lg transition-all duration-200"
                startingClass="opacity-0 translate-y-2"
                endingClass="opacity-0 scale-95"
              >
                <Icon name={m().tone === "bad" ? "circle-x" : m().tone === "info" ? "info" : "circle-check"} size="md" tone={m().tone === "bad" ? "bad" : m().tone === "info" ? "primary" : "ok"} />
                <View class="flex-1">
                  <Text class="text-xs text-popover-foreground">{m().title}</Text>
                </View>
              </Toast>
            );
          }}
        </Each>
      </ToastStack>
    </Overlay>
    </If>
  );
}
