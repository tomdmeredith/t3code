import { Toolbar } from "@base-ui/react/toolbar";
import type { ContextMenuSource } from "@t3tools/contracts";
import { groupIconFallbacks } from "@t3tools/client-runtime/state/project-grouping";
import { useGT } from "gt-react";
import { type RefObject, useLayoutEffect, useRef } from "react";

import { contextMenuSourceOf, openContextMenuFromKeyboard } from "../../contextMenuSource";
import { cn } from "~/lib/utils";
import type { SidebarProjectSnapshot } from "../../sidebarProjectGrouping";
import { ProjectFavicon } from "../ProjectFavicon";
import { pinnedProjectButtonDetails } from "../Sidebar.logic";
import { SidebarHeaderIconButton } from "./SidebarThreadHeader";

export function SidebarPinnedProjectRow(props: {
  projects: readonly SidebarProjectSnapshot[];
  scopeKeys: readonly string[];
  onSelect: (projectKey: string, additive: boolean) => void;
  onContextMenu: (
    project: SidebarProjectSnapshot,
    position: { x: number; y: number },
    source: ContextMenuSource,
  ) => void;
  /** Takes focus when the last button is unpinned while it has focus. */
  emptyFocusRef: RefObject<HTMLElement | null>;
}) {
  const gt = useGT();
  const rootRef = useRef<HTMLDivElement>(null);
  const focusedKeyRef = useRef<string | null>(null);
  const shownKeysRef = useRef<readonly string[]>([]);
  const keySignature = JSON.stringify(props.projects.map((project) => project.projectKey));
  const { emptyFocusRef } = props;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- unpinning the focused button removes it; without this, keyboard focus drops to the page
  useLayoutEffect(() => {
    const shownKeys = JSON.parse(keySignature) as string[];
    const previousKeys = shownKeysRef.current;
    shownKeysRef.current = shownKeys;
    const lostKey = focusedKeyRef.current;
    if (lostKey === null || shownKeys.includes(lostKey)) return;
    focusedKeyRef.current = null;
    if (document.activeElement !== document.body) return;
    const buttons = rootRef.current?.querySelectorAll<HTMLElement>("button") ?? [];
    const neighbor = buttons[Math.min(previousKeys.indexOf(lostKey), buttons.length - 1)];
    (neighbor ?? emptyFocusRef.current)?.focus();
  }, [keySignature, emptyFocusRef]);
  if (props.projects.length === 0) return null;
  const hint = gt`Add or remove from filter: Shift+click`;
  const details = pinnedProjectButtonDetails(props.projects);
  return (
    <Toolbar.Root
      ref={rootRef}
      aria-label={gt`Pinned projects`}
      // Three rows of buttons, then the row scrolls, so many pins never squeeze out the thread list.
      className="mt-1 flex max-h-[5.5rem] flex-wrap items-center gap-0.5 overflow-y-auto"
      // Removing a focused button fires no blur, so a blur means focus left on purpose.
      onBlur={() => {
        focusedKeyRef.current = null;
      }}
    >
      {props.projects.map((project) => {
        const pressed = props.scopeKeys.includes(project.projectKey);
        const detail = details.get(project.projectKey);
        return (
          <Toolbar.Button
            key={project.projectKey}
            aria-pressed={pressed}
            onClick={(event) => props.onSelect(project.projectKey, event.shiftKey)}
            onFocus={() => {
              focusedKeyRef.current = project.projectKey;
            }}
            onKeyDown={openContextMenuFromKeyboard}
            onContextMenu={(event) => {
              event.preventDefault();
              props.onContextMenu(
                project,
                { x: event.clientX, y: event.clientY },
                contextMenuSourceOf(event),
              );
            }}
            render={
              <SidebarHeaderIconButton
                label={detail ? `${project.displayName}, ${detail}` : project.displayName}
                tooltip={
                  <span className="flex flex-col gap-0.5">
                    <span>{project.displayName}</span>
                    {detail ? <span className="text-muted-foreground">{detail}</span> : null}
                    <span className="text-muted-foreground">{hint}</span>
                  </span>
                }
                isActive={pressed}
              />
            }
          >
            <ProjectFavicon
              project={project}
              fallbackProjects={groupIconFallbacks(project.memberProjects, project)}
              className={cn("size-4", !pressed && props.scopeKeys.length > 0 && "opacity-60")}
            />
          </Toolbar.Button>
        );
      })}
    </Toolbar.Root>
  );
}
