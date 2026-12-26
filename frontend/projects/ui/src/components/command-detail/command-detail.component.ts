import { Component, input, output, signal, computed, effect, untracked, inject, DestroyRef } from '@angular/core';
import { DatePipe } from '@angular/common';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { catchError, EMPTY, Subscription, forkJoin, of } from 'rxjs';
import { ButtonModule } from '@openng/optimus-ui/button';
import { DrawerModule } from '@openng/optimus-ui/drawer';
import { TagModule } from '@openng/optimus-ui/tag';
import { TabsModule } from '@openng/optimus-ui/tabs';
import { TooltipModule } from '@openng/optimus-ui/tooltip';
import { MessageService } from '@openng/optimus-ui/api';
import { CommandMessage, EventMessage } from '../../models';
import { EventifyService } from '../../services/eventify.service';
import { JsonViewComponent } from '../json-view/json-view.component';
import { DetailSkeletonComponent } from '../skeletons/detail-skeleton.component';
import { afterMinLoading } from '../../loading-timing';
import { copyToClipboard } from '../../clipboard';
import { prettyJson } from '../../json/json';
import { metadataEntries } from '../../payload';
import { EventDetailComponent } from '../event-detail/event-detail.component';
import { TimelineItemComponent } from '../timeline-item.component';
import { errorDetail } from '../../errors';

@Component({
  selector: 'app-command-detail',
  templateUrl: './command-detail.component.html',
  standalone: true,
  // A column, so the JSON fills what is left of the pane's height.
  host: { class: 'flex flex-col' },
  imports: [
    DatePipe,
    ButtonModule, DrawerModule, TagModule, TabsModule, TooltipModule,
    JsonViewComponent, EventDetailComponent, DetailSkeletonComponent, TimelineItemComponent,
  ],
})
export class CommandDetailComponent {
  private readonly svc = inject(EventifyService);
  private readonly destroyRef = inject(DestroyRef);
  // Provided by the aggregate page, so retry and copy messages show in its toast.
  private readonly messageService = inject(MessageService);

  /** The aggregate the command is for: a command does not say so itself. */

  aggregateType = input.required<string>();

  command = input<CommandMessage | null>(null);
  // Loading follows the id: a refreshed copy of the same command updates its fields without reloading or resetting the tabs.
  private readonly commandId = computed(() => this.command()?.id);
  /** The payload of a command the list has without it. */
  private readonly fetchedPayload = signal<string | undefined>(undefined);
  readonly payload = computed(() => this.command()?.payload ?? this.fetchedPayload());
  readonly notLoaded = 'The payload could not be loaded';
  readonly payloadJson = prettyJson(() => { const text = this.payload(); return text ? { text } : null; });
  readonly metadata = computed(() => metadataEntries(this.command()?.metadata));

  producedEvents = signal<EventMessage[] | null>(null);
  /** Newest first, like the aggregate's events list; the backend returns them oldest first. */
  readonly producedEventsNewestFirst = computed(() => [...(this.producedEvents() ?? [])].reverse());
  loading = signal(false);
  /** Emits once the selected item has finished loading (successfully or not). */
  loaded = output<void>();
  retrying = signal(false);
  activeTab = signal('payload');
  copiedKey = signal<string | null>(null);

  // Produced event drawer
  drawerVisible = signal(false);
  drawerEvent = signal<EventMessage | null>(null);

  private request?: Subscription;

  constructor() {
    effect(() => {
      const id = this.commandId();
      const cmd = untracked(this.command);
      // A new selection cancels the previous request, so a slower earlier response can't show up for this one.
      this.request?.unsubscribe();
      this.producedEvents.set(null);
      this.fetchedPayload.set(undefined);
      this.activeTab.set('payload');
      this.drawerVisible.set(false);
      this.drawerEvent.set(null);
      if (!cmd) { this.loading.set(false); return; }
      const startedAt = Date.now();
      this.loading.set(true);
      const whole = cmd.payload || !cmd.payloadAt ? of(cmd) : this.svc.getCommand(this.aggregateType(), cmd).pipe(
        catchError(err => {
          this.messageService.add({ severity: 'error', summary: 'Error', detail: errorDetail(err, 'Failed to load the payload of this command.') });
          return of(cmd);
        }),
      );
      this.request = forkJoin([this.svc.getEventsOfCommand(this.aggregateType(), cmd), whole]).pipe(
        takeUntilDestroyed(this.destroyRef),
        catchError(err => {
          this.messageService.add({ severity: 'error', summary: 'Error', detail: errorDetail(err, 'Failed to load the events of this command.') });
          this.finishLoading();
          return EMPTY;
        }),
      ).subscribe(([page, { payload }]) => {
        this.fetchedPayload.set(payload);
        this.producedEvents.set(page.events);
        afterMinLoading(startedAt, () => { if (this.commandId() === id) this.finishLoading(); });
      });
    });
  }

  openEvent(event: EventMessage) {
    this.drawerEvent.set(event);
    this.drawerVisible.set(true);
  }

  retry() {
    const cmd = this.command();
    if (!cmd || !this.payload() || this.retrying()) return;
    // Like the skeletons: the spinner stays at least MIN_LOADING_MS, so a fast response doesn't make the button flicker.
    const startedAt = Date.now();
    this.retrying.set(true);
    this.svc.retryCommand({ ...cmd, payload: this.payload() }).pipe(
      takeUntilDestroyed(this.destroyRef),
      catchError(err => {
        afterMinLoading(startedAt, () => {
          this.retrying.set(false);
          this.messageService.add({ severity: 'error', summary: 'Error', detail: errorDetail(err, 'Failed to retry command.') });
        });
        return EMPTY;
      }),
    ).subscribe(() => afterMinLoading(startedAt, () => {
      this.retrying.set(false);
      this.messageService.add({ severity: 'success', summary: 'Retried', detail: 'Command has been resubmitted.' });
    }));
  }

  result(): 'success' | 'failure' | null {
    return this.command()?.result ?? null;
  }

  cause(): string | null {
    return this.command()?.cause ?? null;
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
