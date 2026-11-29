// Motion tokens: every transition and animation in the console takes its timing from here.
import { createAnimatedValue, Easing, reduceMotion } from "nsh";

export const motion = {
  /** Hover washes and color changes on controls. */
  wash: "transition-colors duration-150",
  /** A page or panel coming in. */
  enter: { duration: 180, easing: Easing.out(Easing.cubic) },
  /** A meter's fill moving to a new value. */
  meter: "transition-all duration-300",
} as const;

/** Fades and lifts a page's content in once mounted (at once with reduced motion). */
export function enterValue() {
  const t = createAnimatedValue(reduceMotion() ? 1 : 0);
  if (!reduceMotion()) t.timing(1, motion.enter);
  return t;
}
