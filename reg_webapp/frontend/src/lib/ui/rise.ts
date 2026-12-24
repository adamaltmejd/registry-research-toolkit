/** The `class` of a floating part: `classes`, and the motion by which it
 * arrives and leaves (motion.css). */
export const rise =
  (...classes: string[]) =>
  (state: { open: boolean }) => [
    ...classes,
    state.open ? "motion-rise-in" : "motion-rise-out",
  ];
