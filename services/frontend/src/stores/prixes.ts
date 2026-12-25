import { create } from "zustand";

interface PrixesState {
  prixes: Record<string, string[]> | undefined;
  selected: string | undefined;

  fetch: () => Promise<void>;
  select: (prix: string) => void;
}

export const usePrixesStore = create<PrixesState>((set) => ({
  prixes: undefined,
  selected: undefined,

  fetch: async () => {
    const response = await fetch("/prixes");
    set({ prixes: await response.json() });
  },

  select: (prix: string) => set({ selected: prix }),
}));
