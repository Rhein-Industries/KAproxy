# KAproxy Console: design standards

The console is an operator's tool: dense, quiet, and fast to scan. It targets the desktop family (macOS, Windows,
Linux and desktop browsers) as one design; narrow browser windows get the same pages with a page picker in place of
the sidebar.

## Foundations

- **Tokens.** Every color comes from `theme.json` (shadcn roles plus `ok`, `warn`, `bad`, `info`, their `-tint`s,
  `track`, `row-hover` and `scrim`), in light and dark. No raw colors in pages.
- **Density.** 12 pt table text, 14 pt labels, 32 pt rows and controls (28 pt small), 12 pt panel padding, 4 pt
  spacing scale. Numbers are tabular and right-aligned.
- **Radius.** 6 pt controls, 4 pt small parts (badges, menu rows), 8 pt panels and dialogs.
- **Icons.** Lucide only, through `ui/icon.tsx`, tinted from tokens.
- **The `ui` layer** (`ui/`) owns every control's look and states: `Button`, `IconButton`, `TextField`,
  `SearchField`, `Select`, `Segmented`, `Modal`, `toast`, `Badge`, `Dot`, `Meter`, `Sparkline`, `Panel`, `Stat`,
  `KeyValues`, `DataGrid` / `Row` / `Cell`, `NavItem`, `Empty`, `Skeleton`, `ErrorLine`. Pages compose them and add
  only layout.

## Motion tokens (`ui/motion.ts`)

| Token | Value | Used for |
|---|---|---|
| `wash` | colors, 150 ms | Hover and pressed fills on buttons, rows, nav items, fields |
| `enter` | 180 ms, ease-out cubic | A page fading in and rising 4 pt |
| `meter` | all, 300 ms | A meter's fill moving to a new value |

Reduced motion: pages appear at once, meters jump, the skeleton does not pulse.

## Motion inventory

| Screen | Change | Tool | Tokens |
|---|---|---|---|
| Shell | Switching page | Animated value on opacity and translateY (`Page`) | `enter` |
| Shell | Nav item hover / selected | `transition-colors` | `wash` |
| Every table | Row hover | `transition-colors` on `Row` | `wash` |
| Overview, Models, Apps, Cache | A poll changes a meter | `transition-all` on the indicator | `meter` |
| Overview | Sparklines take a new point | Plot redraw (native) | none |
| Models | A target's health flips | `Dot` color transition | `wash` |
| Keys | New key dialog opens / closes | `Dialog` `animation="fade"` | platform |
| Keys, Cache, Config | Confirm before revoke, clear, reload | System `AlertDialog` | platform |
| All | Toast in / out | `Toast` starting and ending classes, 200 ms | `wash` timing |
| Config | Summary / JSON switch | `Tabs` indicator slides | 200 ms |
| Connect | Connecting | Button `busy`, label changes | none |
