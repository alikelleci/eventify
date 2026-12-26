import { Component, input, output, signal, computed, effect, untracked, inject, DestroyRef } from '@angular/core';
import { DatePipe } from '@angular/common';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { catchError, EMPTY, Subscription } from 'rxjs';
import { ButtonModule } from '@openng/optimus-ui/button';
import { TagModule } from '@openng/optimus-ui/tag';
import { TabsModule } from '@openng/optimus-ui/tabs';
import { TooltipModule } from '@openng/optimus-ui/tooltip';
import { MessageService } from '@openng/optimus-ui/api';
import { EventDetail, EventMessage } from '../../models';
import { EventifyService } from '../../services/eventify.service';
import { JsonViewComponent } from '../json-view/json-view.component';
import { DetailSkeletonComponent } from '../skeletons/detail-skeleton.component';
import { afterMinLoading } from '../../loading-timing';
import { copyToClipboard } from '../../clipboard';
import { errorDetail } from '../../errors';
import { prettyJson } from '../../json/json';
import { metadataEntries } from '../../payload';

@Component({
  selector: 'app-event-detail',
  templateUrl: './event-detail.component.html',
  standalone: true,
  // A column, so the JSON fills what is left of the pane's height.
  host: { class: 'flex flex-col' },
  imports: [
    DatePipe,
    ButtonModule, TagModule, TabsModule, TooltipModule,
    JsonViewComponent, DetailSkeletonComponent,
  ],
})
export class EventDetailComponent {
  private readonly svc = inject(EventifyService);
  private readonly destroyRef = inject(DestroyRef);
  // Provided by the aggregate page.
  private readonly messageService = inject(MessageService);

  event = input<EventMessage | null>(null);
  // Loading follows the id: a refreshed copy of the same event doesn't reload it or reset the tabs.
  private readonly eventId = computed(() => this.event()?.id);

  detail = signal<EventDetail | null>(null);
  loading = signal(false);
  /** Emits once the selected item has finished loading (successfully or not). */
  loaded = output<void>();
  activeTab = signal('payload');
  showDiff = signal(false);
  copiedKey = signal<string | null>(null);

  // Prepared once per loaded event, and only for the tab that is open: payloads can be large.
  readonly payloadJson = prettyJson(() => { const d = this.detail(); return d && { text: d.event.payload }; });
  readonly metadata = computed(() => metadataEntries(this.detail()?.event.metadata));
  readonly stateJson = prettyJson(() => { const s = this.activeTab() === 'state' && this.detail()?.state; return s ? { text: s.payload } : null; });
  // The two sides of the diff. Without a state on one side it compares with an empty object:
  // all green when there was no state before this event, all red when there is none after it.
  readonly diffCurrent = prettyJson(() => this.diffing() ? { text: this.detail()?.state?.payload, comparedWith: this.detail()?.previousState?.payload } : null);
  readonly diffPrevious = prettyJson(() => this.diffing() ? { text: this.detail()?.previousState?.payload } : null);
  // A diff needs both sides known: an unknown state isn't an empty one.
  readonly canDiff = computed(() => {
    const d = this.detail();
    return !!d && d.stateKnown && d.previousStateKnown && !!(d.state || d.previousState);
  });
  readonly diffing = computed(() => this.activeTab() === 'state' && this.showDiff() && this.canDiff());
  /** The state, or its side of the diff; null until all of it is prepared. */
  readonly shownState = computed(() => !this.diffing() ? this.stateJson() : this.diffPrevious() === null ? null : this.diffCurrent());
  /** Shown instead of the state when there is nothing to show. */
  readonly stateNote = computed(() => {
    const d = this.detail();
    if (!d) return null;
    // The events before this one were deleted at a snapshot: the state after it can't be rebuilt.
    if (!d.stateKnown) return '// State unknown: the events before this one were deleted when a snapshot was taken';
    if (this.diffing()) return this.diffCurrent() !== null && this.diffCurrent() === this.diffPrevious() ? '// No changes' : null;
    // Whatever the reason, e.g. its handler returned null. Show diff still shows what was removed.
    return d.state ? null : '// No state';
  });

  private request?: Subscription;

  constructor() {
    effect(() => {
      const id = this.eventId();
      const ev = untracked(this.event);
      // A new selection cancels the previous request, so a slower earlier response can't show up for this one.
      this.request?.unsubscribe();
      this.detail.set(null);
      this.activeTab.set('payload');
      this.showDiff.set(false);
      if (!ev) { this.loading.set(false); return; }
      const startedAt = Date.now();
      this.loading.set(true);
      // Data that is there right away (the website's example screen) shows without a skeleton flashing by.
      let answeredAtOnce = true;
      this.request = this.svc.getEventDetail(ev.aggregateType, ev.aggregateId, ev.sequence).pipe(
        takeUntilDestroyed(this.destroyRef),
        catchError(err => {
          this.messageService.add({ severity: 'error', summary: 'Error', detail: errorDetail(err, 'Failed to load the event details.') });
          this.finishLoading();
          return EMPTY;
        }),
      ).subscribe(detail => {
        // Applications on an older console client don't tell whether a state is known: it always was.
        this.detail.set({ ...detail, stateKnown: detail.stateKnown ?? true, previousStateKnown: detail.previousStateKnown ?? true });
        if (answeredAtOnce) {
          this.finishLoading();
        } else {
          afterMinLoading(startedAt, () => { if (this.eventId() === id) this.finishLoading(); });
        }
      });
      answeredAtOnce = false;
    });
  }

  copy(text: string, key: string) {
    copyToClipboard(text).then(copied => {
      if (copied) {
        this.copiedKey.set(key);
        setTimeout(() => this.copiedKey.set(null), 1500);
      } else {
        this.messageService.add({ severity: 'warn', summary: 'Copy failed', detail: 'Your browser blocked copying. Select the text and copy it manually.' });
      }
    });
  }

  private finishLoading() {
    this.loading.set(false);
    this.loaded.emit();
  }
}
