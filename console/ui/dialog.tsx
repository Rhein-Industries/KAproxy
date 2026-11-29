// A modal dialog: title, body and a footer of actions, over the scrim.
import { type JSX, Text, View } from "nsh";
import { Dialog } from "nsh/base";

export function Modal(props: {
  open: boolean;
  onClose: () => void;
  title: string;
  description?: string;
  footer?: JSX.Element;
  children?: JSX.Element;
}) {
  return (
    <Dialog
      open={props.open}
      onOpenChange={(e) => {
        if (!e.open) props.onClose();
      }}
      animation="fade"
      accessibilityLabel={props.title}
      accessibilityDescription={props.description}
      backdropClass="bg-scrim"
      class="m-auto w-[440px] max-w-full gap-3 rounded-(--radius-lg) border border-border bg-popover p-4 shadow-lg"
    >
      <View class="gap-1">
        <Text role="header" class="text-sm font-semibold text-popover-foreground">
          {props.title}
        </Text>
        <If when={props.description}>
          <Text class="text-xs text-muted-foreground">{props.description}</Text>
        </If>
      </View>
      {props.children}
      <If when={props.footer}>
        <View class="flex-row justify-end gap-2 pt-1">{props.footer}</View>
      </If>
    </Dialog>
  );
}
