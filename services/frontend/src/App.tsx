import { Header } from "./components/Header";
import { PrixDashboard } from "./components/PrixDashboard";
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from "./components/ui/empty";
import { usePrixesStore } from "./stores/prixes";

function NoSelectedPrix() {
  return (
    <Empty>
      <EmptyHeader>
        <EmptyTitle>No prix selected</EmptyTitle>
        <EmptyDescription>
          Start selecting a prix to view its data in real-time
        </EmptyDescription>
      </EmptyHeader>
    </Empty>
  );
}

function App() {
  const selectedPrix = usePrixesStore((state) => state.selected);

  return (
    <>
      <Header />
      {selectedPrix ? <PrixDashboard key={selectedPrix} prix={selectedPrix} /> : <NoSelectedPrix />}
    </>
  );
}

export default App;
