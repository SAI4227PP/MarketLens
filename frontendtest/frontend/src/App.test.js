import { render, screen } from "@testing-library/react";
import LogoProcessor from "./main";

test("renders logo processor header", () => {
  render(<LogoProcessor />);
  expect(screen.getByText(/logo processor/i)).toBeInTheDocument();
});
