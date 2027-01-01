import { Component, DestroyRef, ElementRef, ViewEncapsulation, afterRenderEffect, computed, effect, inject, input, signal, untracked, viewChild } from '@angular/core';
import { EditorState, Extension } from '@codemirror/state';
import { EditorView, lineNumbers } from '@codemirror/view';
import { HighlightStyle, codeFolding, foldGutter, syntaxHighlighting } from '@codemirror/language';
import { json } from '@codemirror/lang-json';
import { unifiedMergeView } from '@codemirror/merge';
import { tags } from '@lezer/highlight';
import { SkeletonModule } from '@openng/optimus-ui/skeleton';
import { MIN_LOADING_MS } from '../../loading-timing';
import { lineDiff } from './line-diff';

const colours = HighlightStyle.define([
  { tag: tags.propertyName, color: 'var(--json-key)' },
  { tag: tags.string, color: 'var(--json-string)' },
  { tag: tags.number, color: 'var(--json-number)' },
  { tag: tags.bool, color: 'var(--json-boolean)' },
  { tag: tags.null, color: 'var(--json-null)' },
]);

const SKELETON_DELAY_MS = 200;
/** Reads as the JSON that comes; more lines than any box shows. */
const SKELETON_LINES = Array.from({ length: 80 }, (_, i) => [
  { indent: 0, width: '0.5rem' }, { indent: 1, width: '9.5rem' }, { indent: 1, width: '7rem' }, { indent: 2, width: '6rem' },
  { indent: 2, width: '8rem' }, { indent: 1, width: '1rem' }, { indent: 1, width: '11rem' }, { indent: 2, width: '5rem' }, { indent: 1, width: '1rem' },
][i % 9]);

/** CodeMirror's own theme, so these win from its defaults. */
const theme = EditorView.theme({
  '.cm-changedLine': { backgroundColor: 'color-mix(in srgb, var(--p-green-500) 14%, transparent) !important' },
  '.cm-changedText': { background: 'color-mix(in srgb, var(--p-green-500) 32%, transparent) !important' },
  '.cm-deletedChunk': { paddingLeft: '0.25rem', backgroundColor: 'color-mix(in srgb, var(--p-red-500) 14%, transparent) !important' },
  '.cm-deletedChunk .cm-deletedText': { background: 'color-mix(in srgb, var(--p-red-500) 32%, transparent) !important' },
  '.cm-changeGutter': { width: '3px', paddingLeft: '1px' },
  '.cm-changedLineGutter': { background: 'var(--p-green-500)' },
  '.cm-deletedLineGutter': { background: 'var(--p-red-500)' },
  '.cm-collapsedLines': { color: 'var(--p-text-muted-color)', background: 'transparent', fontFamily: 'inherit' },
});

const EXTENSIONS: Extension[] = [
  json(), syntaxHighlighting(colours), codeFolding(), theme,
  EditorView.lineWrapping, lineNumbers(), foldGutter({ markerDOM: foldMarker }),
  EditorState.readOnly.of(true), EditorView.editable.of(false),
];

/**
 * JSON, read-only: coloured, with line numbers and foldable (CodeMirror), optionally compared with an earlier version.
 * It takes the height left in its flex column and scrolls inside. Only the lines in view are drawn, so large JSON opens
 * as fast as small. The buttons put in it show in the corner on hover.
 */
@Component({
  selector: 'app-json-view',
  standalone: true,
  imports: [SkeletonModule],
  encapsulation: ViewEncapsulation.None,
  template: `
    <!-- Not seen, but laid out, while the text is prepared: without a size CodeMirror can't tell which lines are in view -->
    <div #box class="json-view-box" [class.invisible]="waiting()" [hidden]="note()"></div>
    @if (waiting() && !note()) {
      <div class="json-view-box json-view-skeleton" role="status" aria-busy="true" aria-label="Loading">
        @if (skeleton()) {
          @for (line of skeletonLines; track $index) { <p-skeleton [width]="line.width" height="6px" [style.margin-left.ch]="line.indent * 2" /> }
        }
      </div>
    }
    @if (note()) { <div class="json-view-box json-view-note">{{ note() }}</div> }
    <div class="json-view-actions"><ng-content /></div>
  `,
  styles: `
    app-json-view {
      --json-background: var(--p-surface-50); --json-border: var(--p-surface-200); --json-gutter: var(--p-surface-500); --json-fold: var(--p-surface-500);
      --json-key: #0f766e; --json-string: #b45309; --json-number: #2563eb; --json-boolean: #7c3aed; --json-null: #64748b;
      display: block; position: relative; flex: 1 1 auto; min-height: 12rem;
    }
    @media (prefers-color-scheme: dark) {
      app-json-view {
        --json-background: var(--p-surface-950); --json-border: var(--p-surface-800); --json-gutter: var(--p-surface-400); --json-fold: var(--p-surface-400);
        --json-key: #5eead4; --json-string: #fcd34d; --json-number: #93c5fd; --json-boolean: #c4b5fd; --json-null: #94a3b8;
      }
    }
    /* Out of the flow: its text doesn't push the height, it scrolls */
    .json-view-box {
      position: absolute; inset: 0; overflow: hidden; border: 1px solid var(--json-border); border-radius: 0.5rem; background: var(--json-background);
      font: 12px/1.55 ui-monospace, 'JetBrains Mono', 'Cascadia Code', 'SF Mono', Menlo, monospace;
    }
    .json-view-skeleton { padding: 0.375rem 0.75rem 0 3rem; }
    /* As high as a line of the text */
    .json-view-skeleton p-skeleton { display: flex; align-items: center; height: 1.55em; }
    .json-view-note { padding: 0.375rem 0.75rem; overflow: auto; color: var(--p-surface-400); }
    .json-view-box .cm-editor { height: 100%; }
    .json-view-box .cm-scroller {
      font: inherit; scrollbar-gutter: stable; scrollbar-width: thin;
      scrollbar-color: color-mix(in srgb, var(--p-surface-400) 60%, transparent) transparent;
    }
    .json-view-box .cm-scroller:focus-visible { outline: 2px solid var(--p-primary-400); outline-offset: -2px; border-radius: 0.5rem; }
    /* Room on the right for the buttons */
    .json-view-box .cm-content { padding: 0.375rem 3rem 0.375rem 0; }
    .json-view-box .cm-line { padding: 0 0.25rem; }
    .json-view-box .cm-gutters { background: transparent; border: none; color: var(--json-gutter); }
    .json-view-box .cm-lineNumbers .cm-gutterElement { min-width: 1.75rem; padding: 0 0.25rem 0 0.5rem; font-size: 11px; font-variant-numeric: tabular-nums; }
    .json-view-box .cm-foldGutter .cm-gutterElement { display: flex; align-items: center; justify-content: center; width: 1.1rem; color: var(--json-fold); cursor: pointer; }
    .json-view-box .cm-foldGutter .cm-gutterElement:hover { color: var(--p-text-color); }
    .json-view-box .cm-foldGutter .pi { --icon-scale: 1; font-size: 9px; }
    .json-view-box .cm-foldPlaceholder { margin: 0 0.15rem; padding: 0 0.3rem; border: 1px solid var(--json-border); border-radius: 0.25rem; background: transparent; color: var(--json-fold); }

    /* Left of the scrollbar, also of one that only shows while scrolling (macOS, width 0) */
    .json-view-actions {
      position: absolute; top: 5px; right: calc(var(--scrollbar-width, 0px) + 14px); z-index: 3; display: flex; align-items: center; gap: 0.25rem;
      border-radius: 9999px; background: var(--json-background); opacity: 0; transition: opacity 0.15s ease-in-out;
    }
    app-json-view:is(:hover, :has(:focus-visible)) .json-view-actions { opacity: 1; }
    @media (hover: none) { .json-view-actions { opacity: 1; } }
  `,
})
export class JsonViewComponent {
  /** Null while it is being prepared: a skeleton shows. */
  readonly value = input.required<string | null>();
  /** Compared with this text: what it lacks shows red, what is new green. */
  readonly original = input<string | null>(null);
  /** Shown instead of the JSON. */
  readonly note = input<string | null>(null);
  readonly ariaLabel = input.required<string>();

  readonly skeletonLines = SKELETON_LINES;
  readonly skeleton = signal(false);
  /** Also while the skeleton is held for its minimum time. */
  readonly waiting = computed(() => this.value() === null || this.skeleton());

  private readonly box = viewChild.required<ElementRef<HTMLElement>>('box');

  constructor() {
    measureScrollbar();
    // Only after a moment, so quick work shows none, and then for a minimum time, so it doesn't flicker.
    let shownAt = 0;
    effect(onCleanup => {
      const pending = this.value() === null;
      const shown = untracked(this.skeleton);
      if (pending === shown) return;
      const wait = pending ? SKELETON_DELAY_MS : Math.max(0, MIN_LOADING_MS - (Date.now() - shownAt));
      const timer = setTimeout(() => { shownAt = Date.now(); this.skeleton.set(pending); }, wait);
      onCleanup(() => clearTimeout(timer));
    });

    let view: EditorView | undefined;
    afterRenderEffect(() => {
      const value = this.value();
      const original = this.original();
      if (value === null) return;
      const state = EditorState.create({
        doc: value,
        extensions: original == null ? EXTENSIONS : [EXTENSIONS, unifiedMergeView({
          original, mergeControls: false, collapseUnchanged: { margin: 3, minSize: 6 }, diffConfig: { override: lineDiff },
        })],
      });
      if (view) {
        view.setState(state);
      } else {
        view = new EditorView({ parent: this.box().nativeElement, state });
        // Read-only, so the text takes no focus: the box itself does, to scroll it with the keyboard.
        view.scrollDOM.tabIndex = 0;
        view.scrollDOM.setAttribute('role', 'region');
      }
      view.scrollDOM.setAttribute('aria-label', this.ariaLabel());
    });
    inject(DestroyRef).onDestroy(() => view?.destroy());
  }
}

function foldMarker(open: boolean): HTMLElement {
  const icon = document.createElement('span');
  icon.className = `pi ${open ? 'pi-chevron-down' : 'pi-chevron-right'}`;
  icon.title = open ? 'Fold' : 'Unfold';
  return icon;
}

/** The width of a thin scrollbar here (0 where scrollbars overlay), once, as --scrollbar-width. */
let scrollbarMeasured = false;
function measureScrollbar() {
  if (scrollbarMeasured) return;
  scrollbarMeasured = true;
  const probe = document.createElement('div');
  probe.style.cssText = 'position:absolute;top:-999px;width:100px;height:100px;overflow:scroll;scrollbar-width:thin';
  document.body.append(probe);
  document.documentElement.style.setProperty('--scrollbar-width', `${probe.offsetWidth - probe.clientWidth}px`);
  probe.remove();
}
