// Text fields: a label, the input, and a line of help or error under it.
import { Text, View } from "nsh";
import { Input } from "nsh/base";

export function TextField(props: {
  label: string;
  value: string;
  onChange: (value: string) => void;
  placeholder?: string;
  description?: string;
  error?: string | null;
  masked?: boolean;
  mono?: boolean;
  autoFocus?: boolean;
  onSubmit?: () => void;
}) {
  return (
    <View class="gap-1">
      <Text class="text-xs font-medium text-foreground">{props.label}</Text>
      <Input
        value={props.value}
        onChange={({ value }) => props.onChange(value)}
        onSubmit={() => props.onSubmit?.()}
        placeholder={props.placeholder}
        masked={props.masked}
        autoFocus={props.autoFocus}
        autoCapitalize="none"
        autoCorrect={false}
        accessibilityLabel={props.label}
        class={`h-8 rounded-(--radius) border bg-card px-2.5 text-sm text-foreground placeholder:text-muted-foreground transition-colors duration-150 focus:border-ring ${
          props.mono ? "font-mono" : ""
        } ${props.error ? "border-bad" : "border-input hover:border-muted-foreground"}`}
      />
      <If when={props.error}>
        <Text class="text-xs text-bad">{props.error}</Text>
      </If>
      <If when={!props.error && props.description}>
        <Text class="text-xs text-muted-foreground">{props.description}</Text>
      </If>
    </View>
  );
}

/** A compact search box over a list or table. */
export function SearchField(props: { value: string; onChange: (value: string) => void; placeholder: string }) {
  return (
    <Input
      value={props.value}
      onChange={({ value }) => props.onChange(value)}
      placeholder={props.placeholder}
      accessibilityLabel={props.placeholder}
      autoCapitalize="none"
      autoCorrect={false}
      class="h-7 w-56 rounded-(--radius) border border-input bg-card px-2 text-xs text-foreground placeholder:text-muted-foreground transition-colors duration-150 focus:border-ring"
    />
  );
}
