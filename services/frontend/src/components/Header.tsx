import { PrixSelection } from "@/components/PrixSelection";
import {
  NavigationMenu,
  NavigationMenuItem,
  NavigationMenuList,
} from "@/components/ui/navigation-menu";
import { Button } from "@base-ui/react/button";

export function Header() {
  return (
    <header className="flex min-h-18 items-center justify-between border-b border-border px-[clamp(20px,5vw,72px)]">
      <NavigationMenu className="w-full max-w-none flex-1 justify-start">
        <NavigationMenuList className="w-full flex-none justify-start">
          <NavigationMenuItem>
            <PrixSelection />
          </NavigationMenuItem>
        </NavigationMenuList>
      </NavigationMenu>
      <Button>
        <a
          href="https://github.com/itnerddk/bigdata"
          target="_blank"
          rel="noopener noreferrer"
        >
          GitHub
        </a>
      </Button>
    </header>
  );
}
