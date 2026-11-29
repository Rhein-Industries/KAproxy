// The console's one icon family: Lucide (ISC license, https://lucide.dev), as SVG assets tinted from tokens.
import { Image } from "nsh";
import activity from "./icons/activity.svg";
import blocks from "./icons/blocks.svg";
import check from "./icons/check.svg";
import chevronDown from "./icons/chevron-down.svg";
import chevronLeft from "./icons/chevron-left.svg";
import chevronRight from "./icons/chevron-right.svg";
import circleCheck from "./icons/circle-check.svg";
import circleX from "./icons/circle-x.svg";
import clock from "./icons/clock.svg";
import copy from "./icons/copy.svg";
import database from "./icons/database.svg";
import download from "./icons/download.svg";
import ellipsis from "./icons/ellipsis.svg";
import externalLink from "./icons/external-link.svg";
import globe from "./icons/globe.svg";
import info from "./icons/info.svg";
import keyRound from "./icons/key-round.svg";
import layers from "./icons/layers.svg";
import list from "./icons/list.svg";
import lock from "./icons/lock.svg";
import logOut from "./icons/log-out.svg";
import monitor from "./icons/monitor.svg";
import moon from "./icons/moon.svg";
import panelLeft from "./icons/panel-left.svg";
import plus from "./icons/plus.svg";
import refreshCw from "./icons/refresh-cw.svg";
import search from "./icons/search.svg";
import server from "./icons/server.svg";
import settings from "./icons/settings.svg";
import share2 from "./icons/share-2.svg";
import slidersHorizontal from "./icons/sliders-horizontal.svg";
import sun from "./icons/sun.svg";
import table from "./icons/table.svg";
import trash from "./icons/trash.svg";
import triangleAlert from "./icons/triangle-alert.svg";
import users from "./icons/users.svg";
import x from "./icons/x.svg";
import zap from "./icons/zap.svg";

const ICONS = {
  activity,
  blocks,
  check,
  "chevron-down": chevronDown,
  "chevron-left": chevronLeft,
  "chevron-right": chevronRight,
  "circle-check": circleCheck,
  "circle-x": circleX,
  clock,
  copy,
  database,
  download,
  ellipsis,
  "external-link": externalLink,
  globe,
  info,
  "key-round": keyRound,
  layers,
  list,
  lock,
  "log-out": logOut,
  monitor,
  moon,
  "panel-left": panelLeft,
  plus,
  "refresh-cw": refreshCw,
  search,
  server,
  settings,
  "share-2": share2,
  "sliders-horizontal": slidersHorizontal,
  sun,
  table,
  trash,
  "triangle-alert": triangleAlert,
  users,
  x,
  zap,
} as const;

export type IconName = keyof typeof ICONS;
export type IconTone = "default" | "muted" | "primary" | "onPrimary" | "ok" | "warn" | "bad";

const TINT: Record<IconTone, string> = {
  default: "tint-foreground",
  muted: "tint-muted-foreground",
  primary: "tint-primary",
  onPrimary: "tint-primary-foreground",
  ok: "tint-ok",
  warn: "tint-warn",
  bad: "tint-bad",
};

const SIZE = { xs: "size-3", sm: "size-3.5", md: "size-4", lg: "size-5" } as const;

/** A decorative icon; the control around it carries the accessible name. */
export function Icon(props: { name: IconName; size?: keyof typeof SIZE; tone?: IconTone }) {
  return (
    <Image
      src={ICONS[props.name]}
      accessibilityElementsHidden
      class={`${SIZE[props.size ?? "md"]} ${TINT[props.tone ?? "default"]}`}
    />
  );
}
