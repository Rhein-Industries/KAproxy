// Dense tables: header and body cells with one padding, alignment and hover for every table in the console.
import { type JSX, Text } from "nsh";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "nsh/base";

/** Column widths: `grow` takes what is left, the rest are fixed. */
export type Width = "xs" | "sm" | "md" | "lg" | "xl" | "grow";
const W: Record<Width, string> = {
  xs: "w-16",
  sm: "w-24",
  md: "w-32",
  lg: "w-44",
  xl: "w-60",
  grow: "flex-1 min-w-32",
};

export type Column = { title: string; width: Width; numeric?: boolean };

export function DataGrid(props: { label: string; columns: Column[]; children: JSX.Element }) {
  return (
    <Table accessibilityLabel={props.label} class="self-stretch">
      <TableHeader>
        <TableRow class="h-8 flex-row items-center border-b border-border bg-muted/50 px-1">
          <Each of={props.columns} key={(c) => c.title}>
            {(c) => (
              <TableHead class={`px-2 ${W[c().width]} ${c().numeric ? "items-end" : ""}`}>
                <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground truncate">{c().title}</Text>
              </TableHead>
            )}
          </Each>
        </TableRow>
      </TableHeader>
      <TableBody>{props.children}</TableBody>
    </Table>
  );
}

/** A body row: 32 points, a hairline under it and a wash under the pointer. */
export function Row(props: { children: JSX.Element; testID?: string }) {
  return (
    <TableRow
      testID={props.testID}
      class="min-h-8 flex-row items-center border-b border-border px-1 py-1 transition-colors duration-150 hover:bg-row-hover"
    >
      {props.children}
    </TableRow>
  );
}

/** A cell; text in it is 12 points, numbers tabular and right-aligned. */
export function Cell(props: { width: Width; numeric?: boolean; mono?: boolean; muted?: boolean; text?: string; children?: JSX.Element }) {
  return (
    <TableCell class={`justify-center px-2 ${W[props.width]} ${props.numeric ? "items-end" : ""}`}>
      <If when={props.text != null} else={props.children}>
        <Text
          class={`text-xs truncate ${props.numeric ? "tabular-nums" : ""} ${props.mono ? "font-mono" : ""} ${
            props.muted ? "text-muted-foreground" : "text-foreground"
          }`}
        >
          {props.text}
        </Text>
      </If>
    </TableCell>
  );
}
