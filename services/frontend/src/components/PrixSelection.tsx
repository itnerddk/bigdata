import { useEffect } from "react";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuPortal,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { usePrixesStore } from "@/stores/prixes";

export function PrixSelection() {
  const prixes = usePrixesStore((state) => state.prixes);
  const fetchPrixes = usePrixesStore((state) => state.fetch);
  const selectedPrix = usePrixesStore((state) => state.selected);
  const setSelectedPrix = usePrixesStore((state) => state.select);

  useEffect(() => {
    void fetchPrixes();
  }, [fetchPrixes]);

  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        render={
          <Button variant="outline" disabled={!prixes}>
            {prixes ? selectedPrix || "Select Prix" : "Loading prixes..."}
          </Button>
        }
      />
      <DropdownMenuContent>
        {Object.entries(prixes || {}).map(([year, prixes]) => (
          <DropdownMenuSub key={year}>
            <DropdownMenuSubTrigger>{year}</DropdownMenuSubTrigger>
            <DropdownMenuPortal>
              <DropdownMenuSubContent>
                {prixes.map((prix) => {
                  const key = `${year}/${prix}`;
                  return (
                    <DropdownMenuItem
                      key={key}
                      onClick={() => setSelectedPrix(key)}
                    >
                      {prix}
                    </DropdownMenuItem>
                  );
                })}
              </DropdownMenuSubContent>
            </DropdownMenuPortal>
          </DropdownMenuSub>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
