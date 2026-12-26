import { Injectable, inject } from '@angular/core';
import { HttpClient, HttpParams } from '@angular/common/http';
import { Observable, switchMap } from 'rxjs';
import { CommandEventsPage, CommandsPage, EventDetail, EventsPage, CommandMessage } from '../models';
import { readJson } from '../json/json';
import { BackendService } from './backend.service';

@Injectable({ providedIn: 'root' })
export class EventifyService {
  private readonly http = inject(HttpClient);
  private readonly backend = inject(BackendService);

  getEvents(aggregateType: string, aggregateId: string, cursor?: number | null, limit = 50): Observable<EventsPage> {
    let params = new HttpParams().set('limit', limit);
    if (cursor != null) params = params.set('cursor', cursor);
    return this.get<EventsPage>(`${this.aggregateUrl(aggregateType, aggregateId)}/events`, params);
  }

  /** An event is found by its aggregate and its sequence in it. */
  getEventDetail(aggregateType: string, aggregateId: string, sequence: number): Observable<EventDetail> {
    return this.get<EventDetail>(`${this.aggregateUrl(aggregateType, aggregateId)}/events/${sequence}`);
  }

  /** The events that name this command as their cause. A command does not say which aggregate it is for. */
  getEventsOfCommand(aggregateType: string, command: CommandMessage): Observable<CommandEventsPage> {
    return this.get<CommandEventsPage>(
      `${this.aggregateUrl(aggregateType, command.aggregateId)}/commands/${encodeURIComponent(command.id)}/events`);
  }

  getCommands(aggregateType: string, aggregateId: string, limit = 500): Observable<CommandsPage> {
    const params = new HttpParams().set('limit', limit);
    return this.get<CommandsPage>(`${this.aggregateUrl(aggregateType, aggregateId)}/commands`, params);
  }

  /** As text: its payloads stay JSON text, with their numbers as written. */
  private get<T>(url: string, params?: HttpParams): Observable<T> {
    return this.http.get(url, { params, responseType: 'text' }).pipe(switchMap(text => readJson<T>(text)));
  }

  /** One application can hold several aggregates, so both parts address it. */
  private aggregateUrl(aggregateType: string, aggregateId: string): string {
    return `${this.backend.baseUrl()}/aggregates/${encodeURIComponent(aggregateType)}/${encodeURIComponent(aggregateId)}`;
  }

  /** The whole command, for one the list has without its payload. */
  getCommand(aggregateType: string, command: CommandMessage): Observable<CommandMessage> {
    return this.get<CommandMessage>(`${this.aggregateUrl(aggregateType, command.aggregateId)}/command`, new HttpParams({ fromObject: { ...command.payloadAt } }));
  }

  retryCommand({ payload, payloadAt, ...command }: CommandMessage): Observable<void> {
    // The payload as it was received, so its numbers are sent again exactly.
    const body = `${JSON.stringify(command).slice(0, -1)},"payload":${payload}}`;
    return this.http.post<void>(`${this.backend.baseUrl()}/commands/retry`, body, { headers: { 'Content-Type': 'application/json' } });
  }
}
