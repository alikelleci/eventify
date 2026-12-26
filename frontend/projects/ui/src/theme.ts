import { provideOptimus } from '@openng/optimus-ui/config';
import { definePreset } from '@openng/optimus-ui-themes';
import Aura from '@openng/optimus-ui-themes/aura';

/** Aura a size smaller: text of 14px at a root of 16px, with less room in the components. Only the components in use are set. */
const EventifyPreset = definePreset(Aura, {
  // A component never takes the line height of what it stands in
  css: '.p-component { line-height: 1.5; }',
  semantic: {
    iconSize: '0.875rem',
    formField: { paddingX: '0.625rem', paddingY: '0.375rem', sm: { fontSize: '0.75rem', paddingX: '0.5rem', paddingY: '0.25rem' } },
    overlay: { popover: { padding: '0.625rem' }, modal: { padding: '1.125rem' } },
  },
  components: {
    button: {
      root: { iconOnlyWidth: '2.25rem', sm: { iconOnlyWidth: '1.75rem' }, lg: { fontSize: '1rem', paddingX: '0.75rem', paddingY: '0.5rem' } },
      css: '.p-button:not(.p-button-sm, .p-button-lg) { font-size: 0.875rem; }',
    },
    drawer: { title: { fontSize: '1.125rem' } },
    tabs: {
      // The line under the tabs is the list's own, not one per tab
      tab: { padding: '0.875rem 1rem', borderWidth: '0', margin: '0' },
      tabpanel: { padding: '0.75rem 1rem 1rem 1rem' },
      activeBar: { bottom: '0' },
      css: '.p-tab { display: block; font-size: 0.875rem; }',
    },
    tag: { root: { fontSize: '0.75rem', padding: '0.125rem 0.375rem' } },
    toast: {
      root: { width: '18.75rem' }, icon: { size: '1rem' }, text: { gap: '0.25rem' }, summary: { fontSize: '0.875rem' }, detail: { fontSize: '0.75rem' },
      closeButton: { width: '1.5rem', height: '1.5rem' }, closeIcon: { size: '0.875rem' },
      // The close button in the corner takes no room from the text
      css: '.p-toast-message { position: relative; } .p-toast-close-button { position: absolute; top: 0.25rem; right: 0.25rem; margin: 0; }',
    },
    tooltip: { root: { padding: '0.375rem 0.625rem' }, css: '.p-tooltip-text { font-size: 0.75rem; }' },
  },
});

/** The Optimus UI theme shared by the console and the website, so both look the same. */
export function provideEventifyTheme() {
  return provideOptimus({
    ripple: true,
    theme: {
      preset: EventifyPreset,
      options: {
        prefix: 'p',
        darkModeSelector: 'system',
        cssLayer: {
          name: 'optimus',
          order: 'theme, base, optimus',
        },
      },
    },
  });
}
