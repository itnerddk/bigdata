import { Header } from "./components/Header";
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
      {selectedPrix ? <p>{selectedPrix}</p> : <NoSelectedPrix />}
    </>
  );
}

export default App;
