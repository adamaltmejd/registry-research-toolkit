import { type RefObject, useEffect } from "react";
import { followSelection } from "./follow_selection";

/** `followSelection` for the life of a column. */
export function useSelectionBar(
  boxRef: RefObject<HTMLElement | null>,
  barRef: RefObject<HTMLElement | null>,
): void {
  useEffect(() => {
    const box = boxRef.current;
    return box ? followSelection(box, () => barRef.current) : undefined;
  }, [boxRef, barRef]);
}
