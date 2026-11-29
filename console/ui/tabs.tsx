// A segmented control over `nsh/base`'s Tabs, for switching views inside a page.
import { Text } from "nsh";
import { Tab, Tabs } from "nsh/base";

export function Segmented(props: { label: string; options: { value: string; title: string }[]; value: string; onChange: (value: string) => void }) {
  return (
    <Tabs
      accessibilityLabel={props.label}
      class="flex-row self-start gap-0.5 rounded-(--radius) bg-muted p-0.5"
      indicatorClass="inset-y-0.5 rounded-(--radius-sm) bg-card shadow-sm transition-all duration-200"
    >
      <Each of={props.options} key={(o) => o.value}>
        {(o) => (
          <Tab
            selected={props.value === o().value}
            onPress={() => props.onChange(o().value)}
            class="group h-6 justify-center rounded-(--radius-sm) px-2.5 focus-visible:ring-2 focus-visible:ring-ring"
          >
            <Text class="text-xs text-muted-foreground group-selected:text-foreground group-selected:font-medium">{o().title}</Text>
          </Tab>
        )}
      </Each>
    </Tabs>
  );
}
